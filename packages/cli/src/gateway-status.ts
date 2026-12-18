import { lstat, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { homeLayout, type LeaseOwner, leaseHeld, readGatewayStoppingMarker, readLeaseOwner } from "@gajae-gateway/home";
import {
	CAPABILITIES,
	GATEWAY_STARTING_GRACE_MS,
	type GatewayStatusResult,
	PROFILE_VERSION,
} from "@gajae-gateway/protocol";
import { GajaewayClient, type GajaewayClientOptions } from "@gajae-gateway/sdk";

export { GATEWAY_STARTING_GRACE_MS };

/** Identifies the read-only liveness client in gateway.status generation diagnostics. */
export const STATUS_CLIENT_NAME = "gajaeway-cli-status";

/** A wedged ordered stop may look like booting only this long before it fails liveness. */
export const GATEWAY_STOPPING_GRACE_MS = 60_000;

export interface GatewayStatusReadOptions extends Pick<GajaewayClientOptions, "signal"> {
	readonly negotiationTimeoutMs?: number;
	readonly requestTimeoutMs?: number;
	readonly connectDeadlineMs?: number;
}

/**
 * A live gateway lease without a listening socket means the process is booting
 * (for example, waiting up to 10 minutes for a recovering broker) or stopping.
 * Treating that window as a failed liveness probe made the healthcheck restart
 * the gateway before boot could finish (#998). A boot older than
 * GATEWAY_STARTING_GRACE_MS is stalled, not legitimately starting, and fails
 * the probe so the healthcheck can restart it.
 */
export async function liveGatewayLease(home: string): Promise<LeaseOwner | undefined> {
	try {
		if (!(await leaseHeld(home, "gateway"))) return undefined;
		const owner = await readLeaseOwner(home, "gateway");
		if (!owner || !Number.isSafeInteger(owner.pid) || owner.pid <= 0) return undefined;
		return owner;
	} catch {
		return undefined;
	}
}

export function bootingGatewayStatus(owner: LeaseOwner): GatewayStatusResult {
	return {
		profileVersion: PROFILE_VERSION,
		capabilities: CAPABILITIES,
		pid: owner.pid,
		startedAt: owner.startedAt,
		schemaVersion: 0,
		lifecycle: "starting",
		readiness: {
			ready: false,
			state: "degraded",
			windowMs: 0,
			failureThreshold: 0,
			reason: "gateway_starting: gateway lease is held but the socket is not accepting connections",
			failure: null,
		},
		sessions: { active: 0 },
	};
}

export function stoppingGatewayStatus(owner: LeaseOwner): GatewayStatusResult {
	return {
		profileVersion: PROFILE_VERSION,
		capabilities: CAPABILITIES,
		pid: owner.pid,
		startedAt: owner.startedAt,
		schemaVersion: 0,
		lifecycle: "stopping",
		readiness: {
			ready: false,
			state: "degraded",
			windowMs: 0,
			failureThreshold: 0,
			reason: "gateway_stopping: gateway lease is held while the socket is closing for an ordered stop",
			failure: null,
		},
		sessions: { active: 0 },
	};
}

/** The socket path this home's gateway config actually binds, or undefined when it cannot be verified. */
async function effectiveGatewaySocketPath(home: string): Promise<string | undefined> {
	const resolvedHome = resolve(home);
	const configPath = join(resolvedHome, "config.json");
	let raw: string;
	try {
		raw = await readFile(configPath, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") {
			const exists = await lstat(configPath).then(
				() => true,
				() => false,
			);
			if (!exists) return homeLayout(resolvedHome).socket;
		}
		return undefined;
	}
	try {
		const parsed = JSON.parse(raw) as unknown;
		if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
		const configured = (parsed as Record<string, unknown>).socketPath;
		if (configured === undefined) return homeLayout(resolvedHome).socket;
		if (typeof configured !== "string" || configured.length === 0) return undefined;
		return resolve(configured);
	} catch {
		return undefined;
	}
}

async function isEffectiveGatewaySocket(socketPath: string, home: string): Promise<boolean> {
	const effective = await effectiveGatewaySocketPath(home);
	return effective !== undefined && resolve(socketPath) === effective;
}

async function socketAcceptsConnections(socketPath: string): Promise<boolean> {
	try {
		const socket = await Bun.connect<undefined>({
			unix: socketPath,
			socket: {
				open() {},
				data() {},
				close() {},
				error() {},
			},
		});
		socket.end();
		return true;
	} catch {
		return false;
	}
}

/**
 * Reads gateway.status, but reports a live booting/stopping process as a
 * degraded `starting` status instead of hanging until the caller's probe
 * timeout. A listener that accepts and then stalls is still a real wedge.
 */
export async function readGatewayStatus(
	socketPath: string,
	home: string,
	options: GatewayStatusReadOptions = {},
): Promise<GatewayStatusResult> {
	if (!(await socketAcceptsConnections(socketPath))) {
		const owner = await liveGatewayLease(home);
		if (owner && (await isEffectiveGatewaySocket(socketPath, home))) {
			const stopping = await readGatewayStoppingMarker(home);
			if (stopping?.pid === owner.pid && (stopping.token === undefined || stopping.token === owner.token)) {
				const elapsedMs = Date.now() - stopping.sinceMs;
				if (elapsedMs > GATEWAY_STOPPING_GRACE_MS)
					throw new Error(
						`gateway stopping probe timed out pid=${owner.pid} elapsedMs=${Math.max(0, Math.floor(elapsedMs))} graceMs=${GATEWAY_STOPPING_GRACE_MS}`,
					);
				return stoppingGatewayStatus(owner);
			}
			const startedAtMs = Date.parse(owner.startedAt);
			const elapsedMs = Date.now() - startedAtMs;
			if (!Number.isFinite(startedAtMs) || elapsedMs > GATEWAY_STARTING_GRACE_MS)
				throw new Error(
					`gateway starting probe timed out pid=${owner.pid} elapsedMs=${Number.isFinite(elapsedMs) ? Math.max(0, Math.floor(elapsedMs)) : "unknown"} graceMs=${GATEWAY_STARTING_GRACE_MS}`,
				);
			return bootingGatewayStatus(owner);
		}
	}
	const client = await GajaewayClient.connectSocketWithBackoff(socketPath, {
		clientName: STATUS_CLIENT_NAME,
		negotiationTimeoutMs: options.negotiationTimeoutMs ?? 10_000,
		requestTimeoutMs: options.requestTimeoutMs ?? 30_000,
		deadlineMs: options.connectDeadlineMs ?? 30_000,
		...(options.signal ? { signal: options.signal } : {}),
	});
	const onAbort = () => void client.close();
	options.signal?.addEventListener("abort", onAbort, { once: true });
	if (options.signal?.aborted) {
		await client.close();
		throw new Error("gateway status probe aborted");
	}
	try {
		return await client.status();
	} finally {
		options.signal?.removeEventListener("abort", onAbort);
		await client.close();
	}
}

export interface GatewayStatusProbeResult {
	readonly ok: boolean;
	readonly status?: GatewayStatusResult;
	readonly error?: string;
}

/** Bounded liveness probe used by `gajaeway healthcheck`. */
export async function probeGatewayStatus(
	socketPath: string,
	home: string,
	timeoutMs: number,
): Promise<GatewayStatusProbeResult> {
	const controller = new AbortController();
	const timer = setTimeout(() => controller.abort(), Math.max(1, timeoutMs));
	timer.unref();
	try {
		const status = await readGatewayStatus(socketPath, home, {
			negotiationTimeoutMs: Math.min(10_000, Math.max(1, timeoutMs)),
			requestTimeoutMs: Math.min(10_000, Math.max(1, timeoutMs)),
			connectDeadlineMs: Math.max(1, timeoutMs),
			signal: controller.signal,
		});
		return { ok: true, status };
	} catch (error) {
		return { ok: false, error: error instanceof Error ? error.message : String(error) };
	} finally {
		clearTimeout(timer);
	}
}
