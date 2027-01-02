import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { tryLockFile } from "@gajae-gateway/home";

const LOCK_WAIT_MS = 10;
const LOCK_ATTEMPTS = 500;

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

/** Serializes read-modify-write cycles across processes with a kernel file lock. */
export async function withFileLock<T>(
	path: string,
	operation: () => Promise<T>,
	message = "the file is locked by another process",
	attempts = LOCK_ATTEMPTS,
): Promise<T> {
	await mkdir(dirname(path), { recursive: true, mode: 0o700 });
	for (let attempt = 0; attempt < attempts; attempt++) {
		const lock = await tryLockFile(path);
		if (lock) {
			try {
				return await operation();
			} finally {
				await lock.release();
			}
		}
		await Bun.sleep(LOCK_WAIT_MS);
	}
	throw new Error(message);
}
