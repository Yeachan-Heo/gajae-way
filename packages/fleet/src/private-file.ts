import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";

/** Parsed contents, or undefined when the file does not exist yet. */
export async function readJson(path: string): Promise<unknown> {
	try {
		return JSON.parse(await readFile(path, "utf8"));
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

/** Atomic owner-only write. */
export async function writeJson(path: string, value: unknown): Promise<void> {
	await mkdir(dirname(path), { recursive: true, mode: 0o700 });
	const staged = `${path}.${randomUUID()}.tmp`;
	await writeFile(staged, `${JSON.stringify(value, null, "\t")}\n`, { mode: 0o600 });
	await rename(staged, path);
}
