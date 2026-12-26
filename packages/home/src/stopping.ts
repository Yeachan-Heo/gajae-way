import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { homeLayout } from "./layout";

/**
 * Written by a gateway process when its ordered stop begins. The socket stops
 * accepting connections before teardown releases the gateway lease, so status
 * readers use this marker to tell an orderly stop apart from a boot and to
 * bound how long a wedged stop may report itself as starting/stopping.
 */
export interface GatewayStoppingMarker {
	readonly pid: number;
	readonly token?: string;
	readonly sinceMs: number;
}

export async function writeGatewayStoppingMarker(home: string, marker: GatewayStoppingMarker): Promise<void> {
	const path = homeLayout(home).stoppingMarker;
	await mkdir(dirname(path), { recursive: true, mode: 0o700 });
	const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`;
	await writeFile(temporary, JSON.stringify(marker), { mode: 0o600 });
	try {
		await rename(temporary, path);
	} catch (error) {
		await rm(temporary, { force: true }).catch(() => {});
		throw error;
	}
}

export async function readGatewayStoppingMarker(home: string): Promise<GatewayStoppingMarker | undefined> {
	try {
		const value = JSON.parse(await readFile(homeLayout(home).stoppingMarker, "utf8")) as Partial<GatewayStoppingMarker>;
		if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
		if (typeof value.pid !== "number" || !Number.isSafeInteger(value.pid) || value.pid <= 0) return undefined;
		if (typeof value.sinceMs !== "number" || !Number.isFinite(value.sinceMs)) return undefined;
		if (value.token !== undefined && typeof value.token !== "string") return undefined;
		return {
			pid: value.pid,
			sinceMs: value.sinceMs,
			...(value.token === undefined ? {} : { token: value.token }),
		};
	} catch {
		return undefined;
	}
}

export async function clearGatewayStoppingMarker(home: string): Promise<void> {
	await rm(homeLayout(home).stoppingMarker, { force: true });
}
