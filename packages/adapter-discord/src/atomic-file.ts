import { mkdir, open, rename } from "node:fs/promises";
import { dirname } from "node:path";

/**
 * Atomic write (tmp + rename) plus an fsync of the temp file and of its directory, so a
 * completed save survives a host crash and never leaves a truncated file behind. Directory
 * fsync is best-effort: platforms that reject fsync on a directory fd still get the atomic
 * rename and the file-level fsync.
 */
let tempCounter = 0;

export async function atomicWriteFile(path: string, payload: string): Promise<void> {
	const directory = dirname(path);
	await mkdir(directory, { recursive: true, mode: 0o700 });
	const tmp = `${path}.${process.pid}.${tempCounter++}.tmp`;
	const handle = await open(tmp, "w", 0o600);
	try {
		await handle.writeFile(payload, "utf8");
		await handle.sync();
	} finally {
		await handle.close();
	}
	await rename(tmp, path);
	try {
		const dirHandle = await open(directory, "r");
		try {
			await dirHandle.sync();
		} finally {
			await dirHandle.close();
		}
	} catch {
		// Best-effort: the rename is already atomic, only the directory entry's durability
		// window widens on platforms that refuse fsync on a directory handle.
	}
}
