import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { GatewayRestartExitCause, GatewayRestartRecord } from "@gajae-gateway/protocol";
import { sanitizeDiagnosticDetail } from "./orchestrator/rebind";

/** Durable gateway process generation history; bounded so status reads stay O(1). */
export const GATEWAY_RESTART_HISTORY_FILE = "gateway-restarts.json";
export const GATEWAY_RESTART_HISTORY_LIMIT = 20;
const GATEWAY_PENDING_EXIT_FILE = "gateway.pending-exit.json";
const STOP_REASON_MAX = 300;

const EXIT_CAUSES: ReadonlySet<string> = new Set<GatewayRestartExitCause>([
	"running",
	"shutdown",
	"owner_restart",
	"signal",
	"broker_unreachable",
	"boot_failure",
	"event_loop_stalled",
	"uncaught_exception",
	"unhandled_rejection",
	"unexpected_exit",
	"unclean_exit",
]);

export function gatewayRestartHistoryPath(home: string): string {
	return join(home, GATEWAY_RESTART_HISTORY_FILE);
}

/** Written by the off-thread liveness watchdog immediately before SIGKILL. */
export function gatewayPendingExitMarkerPath(home: string): string {
	return join(home, GATEWAY_PENDING_EXIT_FILE);
}

interface PendingExitMarker {
	readonly pid: number;
	readonly exitCause: GatewayRestartExitCause;
	readonly stopReason: string | null;
}

function readPendingExitMarker(home: string): PendingExitMarker | undefined {
	const path = gatewayPendingExitMarkerPath(home);
	let raw: string;
	try {
		raw = readFileSync(path, "utf8");
	} catch {
		return undefined;
	}
	try {
		const value = JSON.parse(raw) as Record<string, unknown>;
		if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
		if (typeof value.pid !== "number" || !Number.isSafeInteger(value.pid) || value.pid <= 0) return undefined;
		if (typeof value.exitCause !== "string" || !EXIT_CAUSES.has(value.exitCause)) return undefined;
		if (value.exitCause === "running" || value.exitCause === "unclean_exit") return undefined;
		return {
			pid: value.pid,
			exitCause: value.exitCause as GatewayRestartExitCause,
			stopReason: cleanReason(value.stopReason),
		};
	} catch {
		return undefined;
	}
}

function removePendingExitMarker(home: string): void {
	try {
		unlinkSync(gatewayPendingExitMarkerPath(home));
	} catch {}
}

function sanitizeStopReason(value: string): string {
	// `owner /restart` is the one slash-prefixed stop reason the gateway itself
	// emits; preserve that command while path-aware sanitization redacts any
	// absolute filesystem path (a boot failure can carry a resolved executable path).
	const ownerRestart = /^owner \/restart(?=\s|$)/.exec(value);
	if (ownerRestart) {
		const prefix = ownerRestart[0];
		const remainder = sanitizeDiagnosticDetail(
			value.slice(prefix.length),
			Math.max(0, STOP_REASON_MAX - prefix.length - 1),
		);
		if (remainder.length === 0) return prefix.slice(0, STOP_REASON_MAX);
		return Array.from(`${prefix} ${remainder}`).slice(0, STOP_REASON_MAX).join("");
	}
	return sanitizeDiagnosticDetail(value, STOP_REASON_MAX);
}

function cleanReason(value: unknown): string | null {
	if (typeof value !== "string") return null;
	const cleaned = sanitizeStopReason(value);
	return cleaned.length > 0 ? cleaned : null;
}

function validRecord(value: unknown): GatewayRestartRecord | undefined {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const row = value as Record<string, unknown>;
	if (typeof row.bootId !== "string" || row.bootId.length === 0) return undefined;
	if (typeof row.pid !== "number" || !Number.isSafeInteger(row.pid) || row.pid <= 0) return undefined;
	if (typeof row.startedAt !== "string" || !Number.isFinite(Date.parse(row.startedAt))) return undefined;
	if (row.stoppedAt !== null && (typeof row.stoppedAt !== "string" || !Number.isFinite(Date.parse(row.stoppedAt))))
		return undefined;
	if (typeof row.exitCause !== "string" || !EXIT_CAUSES.has(row.exitCause)) return undefined;
	if (row.stopReason !== null && typeof row.stopReason !== "string") return undefined;
	return {
		bootId: row.bootId,
		pid: row.pid,
		startedAt: row.startedAt,
		stoppedAt: row.stoppedAt as string | null,
		exitCause: row.exitCause as GatewayRestartExitCause,
		stopReason: cleanReason(row.stopReason),
	};
}

/** Reads only valid bounded records; corrupt history is treated as absent, never as authority. */
export function readGatewayRestartHistory(home: string): GatewayRestartRecord[] {
	let raw: string;
	try {
		raw = readFileSync(gatewayRestartHistoryPath(home), "utf8");
	} catch {
		return [];
	}
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!Array.isArray(parsed)) return [];
		const records = parsed.map(validRecord).filter((row): row is GatewayRestartRecord => row !== undefined);
		return records.slice(-GATEWAY_RESTART_HISTORY_LIMIT);
	} catch {
		return [];
	}
}

function writeGatewayRestartHistory(home: string, history: readonly GatewayRestartRecord[]): void {
	mkdirSync(home, { recursive: true, mode: 0o700 });
	const path = gatewayRestartHistoryPath(home);
	const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`;
	writeFileSync(temporary, JSON.stringify(history.slice(-GATEWAY_RESTART_HISTORY_LIMIT), null, 2), { mode: 0o600 });
	renameSync(temporary, path);
}

export interface RecordGatewayStartInput {
	readonly pid: number;
	readonly startedAt: string;
	readonly now?: number;
	readonly bootId?: string;
}

export interface RecordGatewayStartResult {
	readonly bootId: string;
	readonly history: GatewayRestartRecord[];
	readonly previous?: GatewayRestartRecord;
}

/**
 * Appends the current process generation. A still-running predecessor means it
 * died without a recorded stop (SIGKILL, OOM, event-loop watchdog), so its
 * cause is surfaced as `unclean_exit` instead of silently disappearing.
 */
export function recordGatewayStart(home: string, input: RecordGatewayStartInput): RecordGatewayStartResult {
	const nowIso = new Date(input.now ?? Date.now()).toISOString();
	const history = readGatewayRestartHistory(home);
	const pendingExit = readPendingExitMarker(home);
	let previous: GatewayRestartRecord | undefined;
	for (let index = 0; index < history.length; index++) {
		const entry = history[index];
		if (entry?.exitCause !== "running") continue;
		const attributed = pendingExit?.pid === entry.pid ? pendingExit : undefined;
		previous = {
			...entry,
			stoppedAt: nowIso,
			exitCause: attributed?.exitCause ?? "unclean_exit",
			stopReason: attributed
				? (attributed.stopReason ?? "liveness watchdog ended the process before a stop could be recorded")
				: "process ended without recording a stop (detected at next boot)",
		};
		history[index] = previous;
	}
	const bootId = input.bootId ?? randomUUID();
	history.push({
		bootId,
		pid: input.pid,
		startedAt: input.startedAt,
		stoppedAt: null,
		exitCause: "running",
		stopReason: null,
	});
	const bounded = history.slice(-GATEWAY_RESTART_HISTORY_LIMIT);
	writeGatewayRestartHistory(home, bounded);
	// Consume the watchdog marker only after the attributed generation is durable,
	// so an interruption before the history replacement cannot lose its cause.
	removePendingExitMarker(home);
	return { bootId, history: bounded, ...(previous ? { previous } : {}) };
}

export interface RecordGatewayStopInput {
	readonly exitCause: Exclude<GatewayRestartExitCause, "running">;
	readonly stopReason?: string | null;
	readonly pid?: number;
	readonly now?: number;
}

/** Closes the newest running generation; a second call is a harmless no-op. */
export function recordGatewayStop(home: string, input: RecordGatewayStopInput): boolean {
	const history = readGatewayRestartHistory(home);
	for (let index = history.length - 1; index >= 0; index--) {
		const entry = history[index];
		if (entry?.exitCause !== "running") continue;
		if (input.pid !== undefined && entry.pid !== input.pid) continue;
		history[index] = {
			...entry,
			stoppedAt: new Date(input.now ?? Date.now()).toISOString(),
			exitCause: input.exitCause,
			stopReason: cleanReason(input.stopReason),
		};
		writeGatewayRestartHistory(home, history);
		return true;
	}
	return false;
}
