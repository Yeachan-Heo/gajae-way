import type {
	MonitorCoverageClaim as CoverageClaim,
	MonitorCoverageInterval as CoverageInterval,
	MonitorCoverageState as CoverageState,
} from "@gajae-gateway/protocol";
import type { StoreCore } from "./core";

export type { CoverageClaim, CoverageInterval, CoverageState };
export const coverageEnabledKey = (id: string) => `monitor_continuous_coverage:${id}`;
const stateKey = (id: string) => `monitor_coverage:${id}`;
export function coverageInterval(value: unknown): CoverageInterval {
	const range = value as Partial<CoverageInterval> | null;
	if (!range || typeof range.from !== "string" || typeof range.to !== "string")
		throw new Error("coverage requires canonical UTC interval bounds");
	for (const bound of [range?.from, range?.to]) {
		if (
			typeof bound !== "string" ||
			!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(bound) ||
			!Number.isFinite(Date.parse(bound)) ||
			new Date(bound).toISOString() !== bound
		)
			throw new Error("coverage requires canonical UTC interval bounds");
	}
	if (range.from >= range.to) throw new Error("coverage interval must be increasing");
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
export function applyCoverage(state: CoverageState, claim: CoverageClaim, eventType?: string): void {
	const prior = state.claims.find((entry) => entry.claimId === claim.claimId);
	if (prior) {
		if (JSON.stringify(prior) !== JSON.stringify(claim))
			throw new Error("coverage claim conflicts with recorded evidence");
		return;
	}
	state.claims.push(claim);
	for (const gap of state.gaps) {
		if (eventType !== undefined && gap.eventType !== eventType) continue;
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
}
