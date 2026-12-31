import { lstat, readFile } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import {
	homeLayout,
	type LeaseOwner,
	leaseHeld,
	markGatewayServingDrain,
	probeUnixSocketConnect,
	readGatewayServingMarker,
	readGatewayStoppingMarker,
	readLeaseOwner,
	writeGatewayServingMarker,
} from "@gajae-gateway/home";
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
	/** Record successful running observations and legacy drain starts under the home. */
	readonly observeServing?: boolean;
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
export async function effectiveGatewaySocketPath(home: string): Promise<string | undefined> {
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
		// Gateway config rejects relative socket paths; an old relative config has no stable
		// shared base, so never resolve it against the caller's working directory.
		if (!isAbsolute(configured)) return undefined;
		return resolve(configured);
	} catch {
		return undefined;
	}
}

async function isEffectiveGatewaySocket(socketPath: string, home: string): Promise<boolean> {
	const effective = await effectiveGatewaySocketPath(home);
	return effective !== undefined && resolve(socketPath) === effective;
}

type SocketConnectProbe =
	| { readonly accepts: true }
	| { readonly accepts: false; readonly code: string | undefined; readonly error: unknown };

export class GatewaySocketPermissionDeniedError extends Error {
	readonly code: "EPERM" | "EACCES";

	constructor(code: "EPERM" | "EACCES", socketPath: string, cause: unknown) {
		super(`gateway socket connect permission denied (${code}) at ${socketPath}`, { cause });
		this.name = "GatewaySocketPermissionDeniedError";
		this.code = code;
	}
}

function socketConnectErrorCode(error: unknown): string | undefined {
	if (typeof error !== "object" || error === null || !("code" in error)) return undefined;
	const code = (error as { code?: unknown }).code;
	return typeof code === "string" ? code : undefined;
}

function socketPermissionDeniedError(
	socketProbe: SocketConnectProbe,
	socketPath: string,
): GatewaySocketPermissionDeniedError | undefined {
	if (socketProbe.accepts || (socketProbe.code !== "EPERM" && socketProbe.code !== "EACCES")) return undefined;
	return new GatewaySocketPermissionDeniedError(socketProbe.code, socketPath, socketProbe.error);
}

async function probeSocketConnection(socketPath: string): Promise<SocketConnectProbe> {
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
		return { accepts: true };
	} catch (error) {
		const reportedCode = socketConnectErrorCode(error);
		// Bun maps a seccomp EPERM/EACCES on connect(2) or socket(AF_UNIX) to
		// ECONNREFUSED, so recover the real kernel errno before deciding whether the
		// refusal is genuine or the client is sandboxed.
		const native = probeUnixSocketConnect(socketPath);
		if (native?.connected) return { accepts: true };
		return { accepts: false, code: native?.code ?? reportedCode, error };
	}
}

/** True when a listener accepts a Unix socket connection at `socketPath`. */
export async function gatewaySocketAcceptsConnections(socketPath: string): Promise<boolean> {
	const socketProbe = await probeSocketConnection(socketPath);
	if (socketProbe.accepts) return true;
	const denied = socketPermissionDeniedError(socketProbe, socketPath);
	if (denied) throw denied;
	return false;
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
	const socketProbe = await probeSocketConnection(socketPath);
	if (!socketProbe.accepts) {
		// A client-side sandbox can deny connect(2) with EPERM/EACCES even though the
		// gateway lease is readable and the gateway is healthy. Never turn that
		// permission failure into a fabricated stopping/booting status.
		const denied = socketPermissionDeniedError(socketProbe, socketPath);
		if (denied) throw denied;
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
			// A base daemon does not write the stopping marker. If the head CLI has
			// observed this lease serving before, the missing socket is an orderly drain
			// bounded by the stopping grace rather than a stalled boot.
			const serving = await readGatewayServingMarker(home);
			if (serving?.pid === owner.pid && serving.token === owner.token) {
				const now = Date.now();
				let drainingSinceMs = serving.drainingSinceMs;
				if (drainingSinceMs === undefined) {
					drainingSinceMs =
						options.observeServing === false ? now : ((await markGatewayServingDrain(home, owner, now)) ?? now);
				}
				const elapsedMs = now - drainingSinceMs;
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
		const leaseBefore = options.observeServing !== false ? await liveGatewayLease(home) : undefined;
		const status = await client.status();
		if (options.observeServing !== false && status.lifecycle === undefined) {
			const owner = await liveGatewayLease(home);
			if (
				leaseBefore &&
				owner &&
				leaseBefore.pid === status.pid &&
				owner.pid === status.pid &&
				leaseBefore.token === owner.token
			) {
				try {
					await writeGatewayServingMarker(home, {
						pid: owner.pid,
						token: owner.token,
						startedAt: owner.startedAt,
						observedAtMs: Date.now(),
					});
				} catch {
					// The serving observation is a best-effort liveness hint.
				}
			}
		}
		return status;
	} finally {
		options.signal?.removeEventListener("abort", onAbort);
		await client.close();
	}
}

export type GatewayStatusProbeOutcome = "healthy" | "failed" | "inconclusive";

export interface GatewayStatusProbeResult {
	readonly outcome: GatewayStatusProbeOutcome;
	readonly status?: GatewayStatusResult;
	readonly error?: string;
}

export interface GatewayStatusProbeOptions {
	readonly observeServing?: boolean;
}

/** Bounded liveness probe used by `gajaeway healthcheck`. */
export async function probeGatewayStatus(
	socketPath: string,
	home: string,
	timeoutMs: number,
	options: GatewayStatusProbeOptions = {},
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
			...(options.observeServing === undefined ? {} : { observeServing: options.observeServing }),
		});
		return { outcome: "healthy", status };
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		if (error instanceof GatewaySocketPermissionDeniedError) return { outcome: "inconclusive", error: message };
		return { outcome: "failed", error: message };
	} finally {
		clearTimeout(timer);
	}
}
