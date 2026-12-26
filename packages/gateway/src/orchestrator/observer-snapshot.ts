/** A short-lived discovery optimization, never lifecycle or liveness evidence. */
export const OBSERVER_SNAPSHOT_TIMEOUT_MS = 2_000;
export const MAX_SNAPSHOT_BYTES = 32 * 1024 * 1024;
const MAX_SNAPSHOT_ROWS = 200_000;

/** Inactive session ids mapped to the idle activity stamp the broker reported for them. */
export type ObserverSnapshot = ReadonlyMap<string, number>;

function record(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

/**
 * GJC 0.22's semantic list traverses every broker page before emitting a v2
 * result (traversal errors exit nonzero). It has no complete flag on success.
 * Reject partial-page markers as well, rather than accepting another envelope
 * shape as that complete semantic result. Absence always requires exact lookup.
 */
export function parseObserverSnapshot(stdout: string): ObserverSnapshot | undefined {
	if (Buffer.byteLength(stdout) > MAX_SNAPSHOT_BYTES) return undefined;
	try {
		const envelope = record(JSON.parse(stdout));
		const result = record(envelope?.result);
		if (
			envelope?.ok !== true ||
			!result ||
			result.version !== 2 ||
			result.source !== "broker" ||
			result.scope !== "all" ||
			!Number.isSafeInteger(result.indexSeq) ||
			(result.indexSeq as number) < 0 ||
			!Array.isArray(result.sessions) ||
			result.sessions.length > MAX_SNAPSHOT_ROWS ||
			!Array.isArray(result.warnings) ||
			result.warnings.length !== 0
		)
			return undefined;
		for (const source of [envelope, result]) {
			if (
				(source.complete !== undefined && source.complete !== true) ||
				source.continuationCursor != null ||
				source.cursor != null ||
				source.page != null ||
				(source.warnings !== undefined && (!Array.isArray(source.warnings) || source.warnings.length !== 0))
			)
				return undefined;
		}
		const seen = new Set<string>();
		const inactive = new Map<string, number>();
		for (const value of result.sessions) {
			const row = record(value);
			if (!row || typeof row.sessionId !== "string" || !row.sessionId || seen.has(row.sessionId)) return undefined;
			seen.add(row.sessionId);
			const activity = record(row.activity);
			const idleAt = activity?.at;
			if (
				row.live === false &&
				row.deleted === false &&
				(row.ambiguous === undefined || row.ambiguous === false) &&
				(row.terminalUncertain === undefined || row.terminalUncertain === false) &&
				activity?.state === "idle" &&
				typeof idleAt === "number" &&
				Number.isFinite(idleAt) &&
				idleAt > 0 &&
				typeof row.hostIncarnation === "string" &&
				row.hostIncarnation.length > 0 &&
				Number.isSafeInteger(row.endpointGeneration) &&
				(row.endpointGeneration as number) >= 0 &&
				Number.isSafeInteger(row.indexSeq) &&
				(row.indexSeq as number) >= 0 &&
				(row.indexSeq as number) <= (result.indexSeq as number)
			)
				inactive.set(row.sessionId, idleAt);
		}
		return inactive;
	} catch {
		return undefined;
	}
}
