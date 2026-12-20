import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { homeLayout } from "./layout";

/**
 * Head CLI liveness observation for a gateway lease. Older daemons do not write
 * the stopping marker, so a previously observed serving lease lets status and
 * healthcheck recognize a marker-less orderly drain instead of treating the old
 * lease timestamp alone as a stalled boot.
 */
export interface GatewayServingMarker {
	readonly pid: number;
	readonly token: string;
	readonly startedAt: string;
	readonly observedAtMs: number;
	/** Set once a missing socket is first observed for this lease. */
	readonly drainingSinceMs?: number;
}

export async function writeGatewayServingMarker(home: string, marker: GatewayServingMarker): Promise<void> {
	const path = homeLayout(home).servingMarker;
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

export async function readGatewayServingMarker(home: string): Promise<GatewayServingMarker | undefined> {
	try {
		const value = JSON.parse(await readFile(homeLayout(home).servingMarker, "utf8")) as Partial<GatewayServingMarker>;
		if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
		if (typeof value.pid !== "number" || !Number.isSafeInteger(value.pid) || value.pid <= 0) return undefined;
		if (typeof value.token !== "string" || value.token.length === 0) return undefined;
		if (typeof value.startedAt !== "string" || !Number.isFinite(Date.parse(value.startedAt))) return undefined;
		if (typeof value.observedAtMs !== "number" || !Number.isFinite(value.observedAtMs)) return undefined;
		if (
			value.drainingSinceMs !== undefined &&
			(typeof value.drainingSinceMs !== "number" || !Number.isFinite(value.drainingSinceMs))
		)
			return undefined;
		return {
			pid: value.pid,
			token: value.token,
			startedAt: value.startedAt,
			observedAtMs: value.observedAtMs,
			...(value.drainingSinceMs === undefined ? {} : { drainingSinceMs: value.drainingSinceMs }),
		};
	} catch {
		return undefined;
	}
}

export async function clearGatewayServingMarker(home: string): Promise<void> {
	await rm(homeLayout(home).servingMarker, { force: true });
}

/**
 * Marks the first observation of a missing socket for a matching lease. Returns
 * the drain anchor, or undefined when the marker does not belong to this lease.
 * If the update cannot be persisted, the last observed serving time anchors the
 * grace so a read-only home cannot hide a wedged stop indefinitely.
 */
export async function markGatewayServingDrain(
	home: string,
	owner: { readonly pid: number; readonly token: string },
	nowMs: number,
): Promise<number | undefined> {
	const marker = await readGatewayServingMarker(home);
	if (!marker || marker.pid !== owner.pid || marker.token !== owner.token) return undefined;
	if (marker.drainingSinceMs !== undefined) return marker.drainingSinceMs;
	const next: GatewayServingMarker = { ...marker, drainingSinceMs: nowMs };
	try {
		await writeGatewayServingMarker(home, next);
		return nowMs;
	} catch {
		return marker.observedAtMs;
	}
}
