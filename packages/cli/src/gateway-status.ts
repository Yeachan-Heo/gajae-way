import { type LeaseOwner, leaseHeld, readLeaseOwner } from "@gajae-gateway/home";
import { CAPABILITIES, type GatewayStatusResult, PROFILE_VERSION } from "@gajae-gateway/protocol";
import { GajaewayClient, type GajaewayClientOptions } from "@gajae-gateway/sdk";

/** Identifies the read-only liveness client in gateway.status generation diagnostics. */
export const STATUS_CLIENT_NAME = "gajaeway-cli-status";

export interface GatewayStatusReadOptions extends Pick<GajaewayClientOptions, "signal"> {
	readonly negotiationTimeoutMs?: number;
	readonly requestTimeoutMs?: number;
	readonly connectDeadlineMs?: number;
}

/**
 * A live gateway lease without a listening socket means the process is booting
 * (for example, waiting up to 10 minutes for a recovering broker) or stopping.
 * Treating that window as a failed liveness probe made the healthcheck restart
 * the gateway before boot could finish (#998).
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
	const owner = await liveGatewayLease(home);
	if (!(await socketAcceptsConnections(socketPath)) && owner) return bootingGatewayStatus(owner);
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
