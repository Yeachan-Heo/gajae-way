/**
 * Renders the bot avatars and the group picture `assets/mascot-colors.png` from the brand mascot: `bun scripts/render-avatars.ts`.
 *
 * Only the coral body changes colour. It is recoloured in OKLCH, so shading and
 * highlights survive and the eyes, lanyard, badge, and backdrop stay as drawn.
 */
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { Jimp } from "../packages/images/node_modules/jimp";

/** Target hue in degrees, chroma factor, and lightness offset against the coral original. */
const COLORS: Record<string, { readonly hue: number; readonly chroma: number; readonly light: number }> = {
	coral: { hue: 33, chroma: 1, light: 0 },
	tangerine: { hue: 58, chroma: 0.92, light: 0.08 },
	lemon: { hue: 92, chroma: 0.88, light: 0.17 },
	lime: { hue: 128, chroma: 0.95, light: 0.11 },
	mint: { hue: 165, chroma: 0.68, light: 0.1 },
	teal: { hue: 195, chroma: 0.6, light: 0.02 },
	sky: { hue: 235, chroma: 0.72, light: 0.06 },
	cobalt: { hue: 262, chroma: 1, light: -0.08 },
	violet: { hue: 295, chroma: 0.92, light: -0.02 },
	pink: { hue: 355, chroma: 0.9, light: 0.08 },
};
const SOURCE_HUE = 33;
/** The square around the mascot; it also survives the circular crop chat apps apply. */
const CROP = { x: 122, y: 130, w: 790, h: 790 };
const SIZE = 512;
/** Group picture: five in a row, on one continuous backdrop. */
const COLUMNS = 5;
const CELL = { w: 400, h: 430 };
const FIGURE = 440;
const MARGIN = { x: 100, y: 70 };
const BACKDROP = [243, 242, 237] as const;

const toLinear = (value: number) => (value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4);
const toSrgb = (value: number) => (value <= 0.0031308 ? value * 12.92 : 1.055 * value ** (1 / 2.4) - 0.055);
const smooth = (value: number, from: number, to: number) => {
	const t = Math.min(1, Math.max(0, (value - from) / (to - from)));
	return t * t * (3 - 2 * t);
};

function toOklab(r: number, g: number, b: number): [number, number, number] {
	const l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b);
	const m = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b);
	const s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
	return [
		0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s,
		1.9779984951 * l - 2.428592205 * m + 0.4505937099 * s,
		0.0259040371 * l + 0.7827717662 * m - 0.808675766 * s,
	];
}

function fromOklab(light: number, a: number, b: number): [number, number, number] {
	const l = (light + 0.3963377774 * a + 0.2158037573 * b) ** 3;
	const m = (light - 0.1055613458 * a - 0.0638541728 * b) ** 3;
	const s = (light - 0.0894841775 * a - 1.291485548 * b) ** 3;
	return [
		4.0767416621 * l - 3.3077115913 * m + 0.2309699292 * s,
		-1.2684380046 * l + 2.6097574011 * m - 0.3413193965 * s,
		-0.0041960863 * l - 0.7034186147 * m + 1.707614701 * s,
	];
}

const root = join(import.meta.dir, "..");
const output = join(root, "packages/cli/src/avatars");
await mkdir(output, { recursive: true });
const source = (await Jimp.read(join(root, "assets/icon.png"))).crop(CROP);

/**
 * Adds a figure by its brightness relative to its own backdrop, read from the
 * left and right edge of each row. Edges become neutral, so no seam is visible.
 */
function place(group: typeof source, figure: typeof source, left: number, top: number): void {
	const { width, height, data } = figure.bitmap;
	const target = group.bitmap;
	const edge = 12;
	const average = (x: number, y: number, channel: number) => {
		let sum = 0;
		let count = 0;
		for (let row = Math.max(0, y - 6); row <= Math.min(height - 1, y + 6); row++)
			for (let column = x; column < x + edge; column++) {
				sum += data[(row * width + column) * 4 + channel] ?? 0;
				count++;
			}
		return sum / count;
	};
	for (let y = 0; y < height; y++)
		for (let channel = 0; channel < 3; channel++) {
			const from = average(0, y, channel);
			const to = average(width - edge, y, channel);
			const fadeRow = smooth(y, 0, 40) * smooth(height - 1 - y, 0, 40);
			for (let x = 0; x < width; x++) {
				const backdrop = from + ((to - from) * x) / width;
				const fade = fadeRow * smooth(x, 0, 24) * smooth(width - 1 - x, 0, 24);
				const ratio = 1 + ((data[(y * width + x) * 4 + channel] ?? 0) / backdrop - 1) * fade;
				const at = ((top + y) * target.width + left + x) * 4 + channel;
				target.data[at] = Math.min(255, Math.round((target.data[at] ?? 0) * ratio));
			}
		}
}

const rows = Math.ceil(Object.keys(COLORS).length / COLUMNS);
const group = source.clone().resize({ w: MARGIN.x * 2 + CELL.w * COLUMNS, h: MARGIN.y * 2 + CELL.h * rows });
for (let i = 0; i < group.bitmap.data.length; i++) group.bitmap.data[i] = BACKDROP[i % 4] ?? 255;

for (const [index, [name, target]] of Object.entries(COLORS).entries()) {
	const image = source.clone();
	const { data } = image.bitmap;
	const turn = ((target.hue - SOURCE_HUE) * Math.PI) / 180;
	for (let i = 0; i < data.length; i += 4) {
		const [light, a, b] = toOklab(
			toLinear((data[i] ?? 0) / 255),
			toLinear((data[i + 1] ?? 0) / 255),
			toLinear((data[i + 2] ?? 0) / 255),
		);
		// The backdrop is a near-grey; the body and its glow on the floor are not.
		const body = smooth(Math.hypot(a, b), 0.012, 0.05);
		if (body === 0) continue;
		const scale = 1 + (target.chroma - 1) * body;
		const angle = Math.atan2(b, a) + turn;
		const chroma = Math.hypot(a, b) * scale;
		// Deep shadows keep their depth: a lighter body must not lift the mouth.
		const lifted = light + target.light * body * smooth(light, 0.3, 0.6) * (1 - smooth(light, 0.85, 1));
		const rgb = fromOklab(lifted, chroma * Math.cos(angle), chroma * Math.sin(angle));
		for (let channel = 0; channel < 3; channel++)
			data[i + channel] = Math.round(toSrgb(Math.min(1, Math.max(0, rgb[channel] ?? 0))) * 255);
	}
	place(
		group,
		image.clone().resize({ w: FIGURE, h: FIGURE }),
		MARGIN.x + (index % COLUMNS) * CELL.w + (CELL.w - FIGURE) / 2,
		MARGIN.y + Math.floor(index / COLUMNS) * CELL.h + (CELL.h - FIGURE) / 2,
	);
	await Bun.write(
		join(output, `${name}.jpg`),
		await image.resize({ w: SIZE, h: SIZE }).getBuffer("image/jpeg", { quality: 92 }),
	);
}
await group.write(join(root, "assets/mascot-colors.png") as `${string}.png`);
console.log(`rendered ${Object.keys(COLORS).length} avatars into ${output}`);
