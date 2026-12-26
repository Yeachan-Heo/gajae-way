export type QuarantineSubjectKind = "inbound" | "work" | "monitor";

/**
 * Effective broker quarantine predicate. A broker_quarantine row stays immutable
 * and append-only; an operator lift is a separate provenance row bound to that
 * quarantine row's cutover. A later broker cutover supersedes every earlier
 * lift, so an old lift can never silently unquarantine a row re-quarantined by
 * newer authority.
 */
export function activeQuarantineSql(kind: QuarantineSubjectKind, subjectExpr: string, alias = "q"): string {
	return `${alias}.kind = '${kind}' AND ${alias}.subject_id = ${subjectExpr} AND NOT EXISTS (
		SELECT 1 FROM broker_quarantine_lifts ${alias}_lift
		WHERE ${alias}_lift.kind = ${alias}.kind
			AND ${alias}_lift.subject_id = ${alias}.subject_id
			AND ${alias}_lift.quarantine_cutover_id = ${alias}.cutover_id
			AND ${alias}_lift.cutover_seq >= (
				SELECT COALESCE(MAX(${alias}_cutover.rowid), 0) FROM broker_cutovers ${alias}_cutover
			)
	)`;
}
