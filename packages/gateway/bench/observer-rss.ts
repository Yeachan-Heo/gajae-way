import { readFile } from "node:fs/promises";

/**
 * Aggregate RSS of the driver and its child pids. Linux exposes it through
 * /proc; other supported platforms report unavailable (null) rather than a
 * misleading zero.
 */
export async function sampleAggregateRssBytes(
	pids: readonly number[],
	platform: NodeJS.Platform = process.platform,
): Promise<number | null> {
	if (platform !== "linux") return null;
	let total = 0;
	for (const pid of pids) {
		try {
			const status = await readFile(`/proc/${pid}/status`, "utf8");
			const kb = status.match(/^VmRSS:\s+(\d+)\s+kB/m)?.[1];
			if (kb) total += Number(kb) * 1024;
		} catch {
			/* the child may have exited between sampling and the read */
		}
	}
	return total;
}
