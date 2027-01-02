import { createHash } from "node:crypto";
import { AVATARS } from "../../cli/src/avatar";
import { readJson, writeJson } from "./private-file";
import type { GajaeRuntime } from "./runtime";

export type Color = keyof typeof AVATARS;
/** In the order they are handed out; the first is the brand's own red. */
export const COLORS = Object.keys(AVATARS) as readonly Color[];

const NAMED: Readonly<Record<string, Color>> = {
	red: "coral",
	orange: "tangerine",
	yellow: "lemon",
	green: "lime",
	blue: "cobalt",
	purple: "violet",
};

function isColor(value: unknown): value is Color {
	return (COLORS as readonly unknown[]).includes(value);
}

/** The colour a name asks for when it is free, else the first free one, else the least used. */
export function pickColor(name: string, used: readonly Color[]): Color {
	const wanted = NAMED[name] ?? name;
	if (isColor(wanted) && !used.includes(wanted)) return wanted;
	const count = (color: Color) => used.filter((each) => each === color).length;
	return COLORS.reduce((best, color) => (count(color) < count(best) ? color : best));
}

const digests = new Map<string, Color>();

/** Which of our pictures this digest is; undefined for a picture somebody chose themselves. */
export async function colorOf(sha256: string): Promise<Color | undefined> {
	if (digests.size === 0)
		for (const color of COLORS)
			digests.set(
				createHash("sha256")
					.update(await Bun.file(AVATARS[color]).bytes())
					.digest("hex"),
				color,
			);
	return digests.get(sha256);
}

/**
 * The gajae's picture. It lives in the gajae, where `setup` also takes the one it
 * gives a bot, so every messenger shows the same. A missing one is created.
 */
export async function pictureOf(runtime: GajaeRuntime, name: string, color: Color): Promise<Uint8Array<ArrayBuffer>> {
	const script = `set -eu; umask 077; home="$HOME/.gajaeway"; mkdir -p "$home"; chmod 700 "$home"
if [ -s "$home/avatar.jpg" ]; then cat > /dev/null; else base64 -d > "$home/avatar.jpg.tmp"; mv "$home/avatar.jpg.tmp" "$home/avatar.jpg"; fi
base64 < "$home/avatar.jpg"`;
	const picture = Buffer.from(await Bun.file(AVATARS[color]).bytes()).toString("base64");
	const result = await runtime.exec(name, ["sh", "-c", script], picture);
	if (result.exitCode !== 0) throw new Error(`${name}: picture failed: ${result.stderr.trim().slice(-300)}`);
	return new Uint8Array(Buffer.from(result.stdout, "base64"));
}

/** Remembers each gajae's colour here, because a stopped one cannot be asked. Keys are `place/name`. */
export class ColorBook {
	#colors: Map<string, Color> | undefined;

	/** Without a path the book lasts as long as the process. */
	constructor(readonly path?: string) {}

	async all(): Promise<Map<string, Color>> {
		if (!this.#colors) {
			const stored = this.path ? await readJson(this.path) : undefined;
			const entries = stored !== null && typeof stored === "object" ? Object.entries(stored) : [];
			this.#colors ??= new Map(entries.filter((entry): entry is [string, Color] => isColor(entry[1])));
		}
		return this.#colors;
	}

	/** Picks and reserves in one step, so gajaes made at the same moment differ too. */
	async claim(key: string, name: string): Promise<Color> {
		const colors = await this.all();
		const color = pickColor(
			name,
			[...colors].filter(([other]) => other !== key).map(([, used]) => used),
		);
		await this.#store(colors, key, color);
		return color;
	}

	async set(key: string, color: Color | undefined): Promise<void> {
		const colors = await this.all();
		if (colors.get(key) !== color) await this.#store(colors, key, color);
	}

	/** Changes the map before its first await; callers rely on that. */
	async #store(colors: Map<string, Color>, key: string, color: Color | undefined): Promise<void> {
		if (color) colors.set(key, color);
		else colors.delete(key);
		if (this.path) await writeJson(this.path, Object.fromEntries(colors));
	}
}
