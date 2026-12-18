import { lstatSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";

const caseInsensitiveByDevice = new Map<string, boolean>();

function flipAsciiCase(value: string): string {
	let flipped = "";
	let changed = false;
	for (const char of value) {
		const code = char.charCodeAt(0);
		if (code >= 65 && code <= 90) {
			flipped += String.fromCharCode(code + 32);
			changed = true;
		} else if (code >= 97 && code <= 122) {
			flipped += String.fromCharCode(code - 32);
			changed = true;
		} else {
			flipped += char;
		}
	}
	return changed ? flipped : "";
}

/**
 * Probe the volume containing `path` (or its nearest existing ancestor) by looking up a case
 * variant of an existing name. Same-device and same-inode means the volume folds case.
 */
export function isCaseInsensitiveVolume(path: string): boolean {
	let current = resolve(path);
	while (true) {
		let info: ReturnType<typeof lstatSync>;
		try {
			info = lstatSync(current);
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;
			if (code !== "ENOENT" && code !== "ENOTDIR") return false;
			const parent = dirname(current);
			if (parent === current) return false;
			current = parent;
			continue;
		}
		const device = String(info.dev);
		const cached = caseInsensitiveByDevice.get(device);
		if (cached !== undefined) return cached;
		const variantBase = flipAsciiCase(basename(current));
		if (variantBase) {
			try {
				const variant = lstatSync(join(dirname(current), variantBase));
				const insensitive = variant.dev === info.dev && variant.ino === info.ino;
				caseInsensitiveByDevice.set(device, insensitive);
				return insensitive;
			} catch (error) {
				const code = (error as NodeJS.ErrnoException).code;
				if (code === "ENOENT" || code === "ENOTDIR") {
					caseInsensitiveByDevice.set(device, false);
					return false;
				}
			}
		}
		const parent = dirname(current);
		if (parent === current) return false;
		current = parent;
	}
}

export function watcherPathKey(path: string, caseInsensitive: boolean): string {
	if (!caseInsensitive) return path;
	// Case-insensitive macOS filesystems also fold canonically equivalent Unicode names;
	// normalize before lowercasing so NFC/NFD spellings identify the same checkpoint.
	return path.normalize("NFC").toLowerCase().normalize("NFC");
}

export function sameWatcherPath(left: string, right: string, caseInsensitive: boolean): boolean {
	return watcherPathKey(left, caseInsensitive) === watcherPathKey(right, caseInsensitive);
}
