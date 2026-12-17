import type {
	MonitorCoverageClaim as CoverageClaim,
	MonitorCoverageInterval as CoverageInterval,
	MonitorCoverageState as CoverageState,
} from "@gajae-gateway/protocol";
import type { StoreCore } from "./core";

export type { CoverageClaim, CoverageInterval, CoverageState };
export const coverageEnabledKey = (id: string) => `monitor_continuous_coverage:${id}`;
const stateKey = (id: string) => `monitor_coverage:${id}`;
/** Fixed validation messages safe to return to socket callers. */
export class CoverageInputError extends Error {}
export class InvalidCoverageBoundsError extends CoverageInputError {
	readonly name = "InvalidCoverageBoundsError";
}
export function coverageInterval(value: unknown): CoverageInterval {
	const range = value as Partial<CoverageInterval> | null;
	if (!range || typeof range.from !== "string" || typeof range.to !== "string")
		throw new InvalidCoverageBoundsError("coverage requires canonical UTC interval bounds");
	for (const bound of [range?.from, range?.to]) {
		if (
			typeof bound !== "string" ||
			!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(bound) ||
			!Number.isFinite(Date.parse(bound)) ||
			new Date(bound).toISOString() !== bound
		)
			throw new InvalidCoverageBoundsError("coverage requires canonical UTC interval bounds");
	}
	if (range.from >= range.to) throw new InvalidCoverageBoundsError("coverage interval must be increasing");
	return { from: range.from, to: range.to };
}
export function readCoverage(core: StoreCore, id: string): CoverageState {
	const raw = core.metaGet(stateKey(id));
	return raw ? JSON.parse(raw) : { pending: [], gaps: [], claims: [] };
}
export function saveCoverage(core: StoreCore, id: string, state: CoverageState): void {
	core.metaSet(stateKey(id), JSON.stringify(state));
}
/** Subtract only proven intersections. Time and successful prose carry no authority. */
export function applyCoverage(state: CoverageState, claim: CoverageClaim): void {
	const prior = state.claims.find((entry) => entry.claimId === claim.claimId);
	if (prior) {
		if (JSON.stringify(prior) !== JSON.stringify(claim))
			throw new CoverageInputError("coverage claim conflicts with recorded evidence");
		return;
	}
	state.claims.push(claim);
	for (const gap of state.gaps) subtractClaim(gap, claim);
}

export function subtractClaim(gap: CoverageState["gaps"][number], claim: CoverageClaim): void {
	if (claim.actor === "monitor" && gap.eventType !== claim.eventType) return;
	let changed = false;
	gap.remaining = gap.remaining.flatMap((range) => {
		if (claim.to <= range.from || claim.from >= range.to) return [range];
		changed = true;
		const rest: CoverageInterval[] = [];
		if (range.from < claim.from) rest.push({ from: range.from, to: claim.from });
		if (range.to > claim.to) rest.push({ from: claim.to, to: range.to });
		return rest;
	});
	if (changed) gap.claims.push(claim);
}

/** Count bounded gap fragments, not whole gaps: a single gap can accumulate many claims. */
export function coveragePage(state: CoverageState, offset: number): CoverageState & { nextOffset?: number } {
	const end = offset + 8;
	const gaps: CoverageState["gaps"] = [];
	let index = 0;
	for (const gap of state.gaps) {
		const fragments = Math.max(1, Math.ceil(Math.max(gap.remaining.length, gap.claims.length) / 4));
		const start = Math.max(0, offset - index) * 4;
		const stop = Math.min(fragments, end - index) * 4;
		if (start < stop)
			gaps.push({ ...gap, remaining: gap.remaining.slice(start, stop), claims: gap.claims.slice(start, stop) });
		index += fragments;
		if (index > end) break;
	}
	return {
		pending: state.pending.slice(offset, end),
		claims: state.claims.slice(offset, end),
		gaps,
		...(Math.max(index, state.pending.length, state.claims.length) > end ? { nextOffset: end } : {}),
	};
}
