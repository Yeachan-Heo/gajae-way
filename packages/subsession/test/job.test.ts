import { describe, expect, test } from "bun:test";
import {
	abandonCompletionResteer,
	appendAttempt,
	applyReconciliation,
	classifyWorkEvidence,
	clearCompletionCheck,
	closeAttempt,
	createLaneJobRecord,
	isValidIntegrationRef,
	type JobAttempt,
	LANE_JOB_SCHEMA_VERSION,
	LaneJobError,
	MAX_STALLED_CONTINUATIONS,
	type PlanContinuationInput,
	parseLaneJobRecord,
	planContinuation,
	projectAttemptOutcome,
	type RepositoryFacts,
	recordChecksRetry,
	recordCompletionResteer,
	retainedReportReason,
	settleAwaitingChecks,
	transitionToAwaitingChecks,
} from "../src/job";
import { ATTEMPT_ENDED_CODES, projectOpState } from "../src/status";

const SESSION = "ad2f2494-2584-4d13-b7b6-c6ac24a1087f";
const SESSION_B = "bf3c1350-3695-5e24-c8c7-d7bd35021980";
const NOW = new Date("2026-08-27T12:00:00.000Z");

function record() {
	return createLaneJobRecord({
		jobId: "lanejob-project-issue-10-lane-jobs",
		branch: "feat/issue-10-lane-jobs-takeover",
		worktreePath: "/wt/lane-jobs",
		sessionId: SESSION,
		now: () => NOW,
	});
}

test("#945 retained report reason follows the actual privacy rejection", () => {
	const owner = { kind: "persona" as const, originKey: "discord/dm/owner/peer=owner" };
	expect(retainedReportReason(owner, "unauthorized_destination")).toBe("unauthorized_destination");
	expect(retainedReportReason(owner, "owner_unavailable")).toBe("missing_parent");
	expect(retainedReportReason(null, "owner_missing")).toBe("unauthorized_destination");
});

test("#934 private hold receipts round-trip without granting continuation authority", () => {
	const event = {
		id: `lane-report-${"a".repeat(64)}`,
		sequence: 1,
		opRef: null,
		at: NOW.toISOString(),
		state: "awaiting_operator",
		reason: "execution end unproven",
		body: "Owner must reconcile execution before taking action.",
		owner: null,
		execution: "unproven",
		observationActive: true,
		nextAction: "Do not replay.",
		routing: "no_target",
		routingFailure: "owner_missing",
	} as const;
	const trackedId = `lane-report-${"b".repeat(64)}`;
	const saved = { ...record(), state: "awaiting_operator", holdEvents: [event], holdReportIds: [trackedId] };
	const parsed = parseLaneJobRecord(JSON.stringify(saved));
	expect(parsed.holdEvents).toEqual([event]);
	expect(parsed.holdReportIds).toEqual([trackedId]);
	expect(planContinuation({ ...planInput(), record: parsed }).action).toBe("hold_for_operator");
	for (const invalid of [
		{ ...event, routing: "admitted", routingFailure: undefined },
		{ ...event, body: "가".repeat(700) },
		{ ...event, sequence: 0 },
		{ ...event, id: "not-a-report" },
	])
		expect(() => parseLaneJobRecord(JSON.stringify({ ...saved, holdEvents: [invalid] }))).toThrow();
	expect(() => parseLaneJobRecord(JSON.stringify({ ...saved, holdEvents: [event, event] }))).toThrow();
	expect(() => parseLaneJobRecord(JSON.stringify({ ...saved, holdReportIds: [trackedId, trackedId] }))).toThrow();
	expect(() => parseLaneJobRecord(JSON.stringify({ ...saved, holdReportIds: ["not-a-report"] }))).toThrow();
});

function repo(overrides: Partial<RepositoryFacts> = {}): RepositoryFacts {
	return {
		headSha: undefined,
		// A job's starting HEAD: HEAD moves are progress only past this SHA.
		baselineSha: "0".repeat(40),
		dirtyFiles: 0,
		observedAt: NOW.toISOString(),
		...overrides,
	};
}

function attempt(overrides: Partial<JobAttempt> = {}): JobAttempt {
	return {
		opRef: "gw-lanejob-01hq00000000",
		sessionId: SESSION,
		startedAt: NOW.toISOString(),
		...overrides,
	};
}

function planInput(overrides: Partial<PlanContinuationInput> = {}): PlanContinuationInput {
	return {
		record: record(),
		repository: repo(),
		latestAttempt: null,
		session: { live: true, deleted: false, locatorMatches: true },
		workComplete: false,
		...overrides,
	};
}

const deadlineKillBody = {
	status: {
		status: "failed" as const,
		acceptedAt: 1,
		terminalAt: 1_800_001,
		error: { code: "prompt_deadline_exceeded", message: "Prompt deadline exceeded." },
	},
};

describe("op projection: error.code surfaces and deadline kills are attempt_ended", () => {
	test("parseStatusReport keeps the failure envelope instead of dropping it", () => {
		// covered through parseStatusReport in status.test.ts additions
		expect(ATTEMPT_ENDED_CODES).toContain("prompt_deadline_exceeded");
	});

	test("a failed op with prompt_deadline_exceeded projects to attempt_ended", () => {
		const projected = projectOpState(deadlineKillBody.status);
		expect(projected).toBe("attempt_ended");
	});

	test("projectAttemptOutcome maps a deadline kill to a continuable job, never failure or hold", () => {
		const next = projectAttemptOutcome({ status: deadlineKillBody.status });
		expect(next.state).toBe("attempt_ended");
	});

	test("an ordinary failed op (no code / other code) stays failed", () => {
		expect(projectOpState({ status: "failed" })).toBe("failed");
		expect(
			projectOpState({
				status: "failed",
				receiptState: "present",
				error: { code: "provider_overloaded" },
			}),
		).toBe("failed");
	});

	test("an ordinary failed op holds the job instead of entering the deadline continuation path", () => {
		for (const status of [
			{ status: "failed" as const },
			{ status: "failed" as const, error: { code: "provider_overloaded" } },
		])
			expect(projectAttemptOutcome({ status }).state).toBe("awaiting_operator");
	});

	test("terminal_uncertain still lands in awaiting_operator - no papering over", () => {
		const uncertain = projectAttemptOutcome({ status: { status: "unknown", receiptState: "unknown" } });
		expect(uncertain.state).toBe("awaiting_operator");
		const missingReceipt = projectAttemptOutcome({
			status: { status: "terminal_ok", receiptState: "missing", outcome: { reason: "end_turn" } },
		});
		expect(missingReceipt.state).toBe("awaiting_operator");
	});
});

describe("durable record schema: versioned, frozen, fail-closed", () => {
	test("createLaneJobRecord produces a current-version record with identity that outlives ops", () => {
		const created = record();
		expect(created.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(created.jobId).toBe("lanejob-project-issue-10-lane-jobs");
		expect(created.state).toBe("running");
		expect(created.attempts).toHaveLength(0);
		expect(created.checkpoints).toHaveLength(0);
		expect(Object.isFrozen(created)).toBe(true);
	});

	test("round-trips through parseLaneJobRecord", () => {
		let current = appendAttempt(record(), attempt());
		current = applyReconciliation({
			record: current,
			repository: repo({ headSha: "a".repeat(40) }),
			classification: "progressed",
		});
		const parsed = parseLaneJobRecord(JSON.stringify(current));
		expect(parsed).toEqual(current);
		expect(parsed.checkpoints[0].sha).toBe("a".repeat(40));
	});

	test("round-trips repository identity and its managed repository path", () => {
		const created = createLaneJobRecord({
			jobId: "lanejob-project-issue-10-lane-jobs",
			branch: "work/lane-jobs",
			worktreePath: "/wt/lane-jobs",
			repository: "https://example.test/project.git",
			repositoryPath: "/home/user/.gajaeway/repositories/lane-jobs",
			now: () => NOW,
		});
		const parsed = parseLaneJobRecord(JSON.stringify(created));
		expect(parsed.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(parseLaneJobRecord(JSON.stringify(parsed))).toEqual(created);
		expect(parseLaneJobRecord(JSON.stringify({ ...created, schemaVersion: 3 })).schemaVersion).toBe(
			LANE_JOB_SCHEMA_VERSION,
		);
		expect(parsed.lane.repository).toBe("https://example.test/project.git");
		expect(parsed.lane.repositoryPath).toBe("/home/user/.gajaeway/repositories/lane-jobs");
	});

	test("refuses an unknown schemaVersion (migration boundary, fail closed)", () => {
		const raw = JSON.stringify({ ...JSON.parse(JSON.stringify(record())), schemaVersion: 999 });
		expect(() => parseLaneJobRecord(raw)).toThrow(/schemaVersion/);
		// Dev v5 semantics accepted only versions 1-5, so they reject this v6
		// record instead of normalizing and dropping #834 reclamation/provenance.
		// This build also refuses versions it does not know (v7+).
		expect(() =>
			parseLaneJobRecord(JSON.stringify({ ...record(), schemaVersion: LANE_JOB_SCHEMA_VERSION + 1 })),
		).toThrow(/schemaVersion/);
	});

	test("reads dev v4, v5, and v6 records and upgrades them to v7", () => {
		expect(LANE_JOB_SCHEMA_VERSION).toBe(7);
		const hold = {
			id: `lane-report-${"a".repeat(64)}`,
			sequence: 1,
			opRef: null,
			at: NOW.toISOString(),
			state: "awaiting_operator" as const,
			reason: "execution end unproven",
			body: "Owner must reconcile execution.",
			owner: null,
			execution: "unproven" as const,
			observationActive: true,
			nextAction: "Do not replay.",
			routing: "no_target" as const,
			routingFailure: "owner_missing" as const,
		};
		const fromV4 = parseLaneJobRecord(JSON.stringify({ ...record(), schemaVersion: 4, holdEvents: [hold] }));
		expect(fromV4.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(fromV4.holdEvents).toEqual([hold]);
		const report = {
			id: `lane-report-${"f".repeat(64)}`,
			opRef: "gw-lanejob-01hq00000000",
			at: NOW.toISOString(),
			body: "private retained report",
			owner: { kind: "lane" as const, name: "parent", rootOriginKey: null },
			reason: "unavailable_root" as const,
			state: "retained" as const,
		};
		const fromV5 = parseLaneJobRecord(JSON.stringify({ ...record(), schemaVersion: 5, retainedReports: [report] }));
		expect(fromV5.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(fromV5.retainedReports).toEqual([report]);

		const closed = closeAttempt({
			record: appendAttempt(record(), attempt()),
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		const disposition = {
			key: "dispose-key",
			opRef: attempt().opRef,
			actor: "local-operator",
			reason: "reviewed",
			evidence: "review:1022",
			at: NOW.toISOString(),
			priorState: "awaiting_operator" as const,
			executionEndUnproven: true as const,
		};
		const disposed = { ...closed, state: "disposed" as const, disposition };
		const parsedDisposition = parseLaneJobRecord(JSON.stringify({ ...disposed, schemaVersion: 6 }));
		expect(parsedDisposition.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(parsedDisposition.disposition).toEqual(disposition);
		expect(() =>
			parseLaneJobRecord(
				JSON.stringify({ ...disposed, schemaVersion: 6, disposition: { ...disposition, actor: "discord/dm/owner" } }),
			),
		).toThrow(/executionEndUnproven/);
		expect(() =>
			parseLaneJobRecord(
				JSON.stringify({ ...disposed, schemaVersion: 6, disposition: { ...disposition, executionEndUnproven: false } }),
			),
		).toThrow(/executionEndUnproven/);
	});

	test("writes v7 for #834 reclamation and integration provenance, fenced from dev v6 readers", () => {
		expect(LANE_JOB_SCHEMA_VERSION).toBe(7);
		const created = createLaneJobRecord({
			jobId: "lanejob-project-issue-10-lane-jobs",
			branch: "work/lane-jobs",
			worktreePath: "/wt/lane-jobs",
			integrationRef: "dev",
			integrationUrl: "https://example.test/project.git",
			now: () => NOW,
		});
		expect(created.schemaVersion).toBe(7);
		const reclaimed = parseLaneJobRecord(
			JSON.stringify({
				...created,
				state: "done",
				attempts: [{ ...attempt(), endedAt: NOW.toISOString(), endState: "completed" }],
				reclaimedAt: NOW.toISOString(),
				reclaimIntentAt: NOW.toISOString(),
				reclaimIntentState: "done",
				reclaimIntentUpdatedAt: NOW.toISOString(),
				reclaimHeadSha: "a".repeat(40),
			}),
		);
		expect(reclaimed.schemaVersion).toBe(7);
		expect(reclaimed.integrationRef).toBe("dev");
		expect(reclaimed.integrationUrl).toBe("https://example.test/project.git");
		expect(reclaimed.reclaimedAt).toBe(NOW.toISOString());
		expect(reclaimed.reclaimIntentAt).toBe(NOW.toISOString());
		expect(reclaimed.reclaimHeadSha).toBe("a".repeat(40));
		const deleting = parseLaneJobRecord(
			JSON.stringify({
				...created,
				state: "done",
				attempts: [{ ...attempt(), endedAt: NOW.toISOString(), endState: "completed" }],
				reclaimIntentAt: NOW.toISOString(),
				reclaimIntentState: "done",
				reclaimIntentUpdatedAt: NOW.toISOString(),
				reclaimHeadSha: "a".repeat(40),
				reclaimDeletingAt: NOW.toISOString(),
			}),
		);
		expect(deleting.reclaimDeletingAt).toBe(NOW.toISOString());
		expect(() =>
			parseLaneJobRecord(
				JSON.stringify({
					...created,
					state: "done",
					attempts: [{ ...attempt(), endedAt: NOW.toISOString(), endState: "completed" }],
					reclaimDeletingAt: NOW.toISOString(),
				}),
			),
		).toThrow(/reclaimDeletingAt requires/);
		// Dev v6 semantics accepted only versions 1-6, so a v7 record carrying
		// #834 reclamation/integration provenance is unreadable to them rather
		// than normalized with those landing-proof fields silently dropped.
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), schemaVersion: 8 }))).toThrow(/schemaVersion/);
	});

	test("accepts valid Git branch names with + for integration provenance", () => {
		expect(isValidIntegrationRef("feature/a+b")).toBe(true);
		expect(isValidIntegrationRef("release/v1.0+meta")).toBe(true);
		expect(isValidIntegrationRef("dev")).toBe(true);
		expect(isValidIntegrationRef("--upload-pack=x")).toBe(false);
		expect(isValidIntegrationRef("a..b")).toBe(false);
		expect(isValidIntegrationRef("bad name")).toBe(false);
		expect(isValidIntegrationRef("glob/*")).toBe(false);
	});

	test("reads a version-1 record without repository metadata", () => {
		const raw = JSON.stringify({ ...JSON.parse(JSON.stringify(record())), schemaVersion: 1 });
		const parsed = parseLaneJobRecord(raw);
		expect(parsed.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(parsed.lane.repository).toBeUndefined();
	});

	test("reads a version-2 record with repository identity but without a managed path", () => {
		const created = record();
		const raw = JSON.stringify({
			...created,
			schemaVersion: 2,
			lane: { ...created.lane, repository: "https://example.test/project.git" },
		});
		const parsed = parseLaneJobRecord(raw);
		expect(parsed.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
		expect(parsed.lane.repository).toBe("https://example.test/project.git");
		expect(parsed.lane.repositoryPath).toBeUndefined();
	});

	test("rejects relative managed repository paths at creation and parse", () => {
		expect(() =>
			createLaneJobRecord({
				jobId: "lanejob-project-issue-10-lane-jobs",
				branch: "work/lane-jobs",
				worktreePath: "/wt/lane-jobs",
				repositoryPath: "relative/repository",
			}),
		).toThrow(/absolute path/);
		const raw = JSON.stringify({
			...record(),
			lane: { branch: "work/lane-jobs", worktreePath: "/wt/lane-jobs", repositoryPath: "relative/repository" },
		});
		expect(() => parseLaneJobRecord(raw)).toThrow(/absolute path/);
	});

	test("refuses corrupt JSON and structural garbage instead of coercing", () => {
		expect(() => parseLaneJobRecord("{not json")).toThrow(LaneJobError);
		expect(() => parseLaneJobRecord("42")).toThrow(/JSON object/);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), state: "vibes" }))).toThrow(/state/);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), jobId: "nope" }))).toThrow(/jobId/);
		expect(() =>
			parseLaneJobRecord(JSON.stringify({ ...record(), lane: { branch: "", worktreePath: "/wt" } })),
		).toThrow(/branch/);
		expect(() =>
			parseLaneJobRecord(JSON.stringify({ ...record(), lane: { branch: "b", worktreePath: "wt" } })),
		).toThrow(/worktreePath/);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), sessions: ["not-a-session"] }))).toThrow(
			/session id/,
		);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), updatedAt: "yesterday-ish" }))).toThrow(/timestamp/);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), stalledContinuations: -2 }))).toThrow(/non-negative/);
		expect(() => parseLaneJobRecord(JSON.stringify({ ...record(), reportSource: "vibes" }))).toThrow(/reportSource/);
	});

	test("jobId length bound is enforced at construction AND parse (injective hex fits)", () => {
		// A 64-byte worker name encodes to exactly 128 hex chars: the longest
		// jobId the schema accepts.
		const maxName = "a".repeat(64);
		const maxId = `lanejob-${Buffer.from(maxName, "utf8").toString("hex")}`;
		expect(maxId.length).toBe(8 + 128);
		expect(() => createLaneJobRecord({ jobId: maxId, branch: "b", worktreePath: "/wt" })).not.toThrow();
		// One char more is refused, both on create and on parse.
		const overId = `lanejob-${"a".repeat(129)}`;
		expect(() => createLaneJobRecord({ jobId: overId, branch: "b", worktreePath: "/wt" })).toThrow(/jobId/);
		expect(() =>
			parseLaneJobRecord(JSON.stringify({ ...JSON.parse(JSON.stringify(record())), jobId: overId })),
		).toThrow(/jobId/);
	});

	test("stalled budget does not hold when HEAD just moved past the baseline (repo-first wins)", () => {
		const baseline = "a".repeat(40);
		const moved = "b".repeat(40);
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			endedAt: NOW.toISOString(),
		});
		// Drive the stall counter to the bound with zero checkpoints.
		current = { ...current, stalledContinuations: MAX_STALLED_CONTINUATIONS, baselineSha: baseline };
		const decision = planContinuation(
			planInput({
				record: current,
				repository: repo({ headSha: moved, baselineSha: baseline }),
				latestAttempt: current.attempts[0],
			}),
		);
		expect(decision.action).not.toBe("hold_for_operator");
		// Repository-first reconciliation then records B and resets the counter.
		const reconciled = applyReconciliation({
			record: current,
			repository: repo({ headSha: moved, baselineSha: baseline }),
			classification: "progressed",
		});
		expect(reconciled.checkpoints.map((checkpoint) => checkpoint.sha)).toEqual([moved]);
		expect(reconciled.stalledContinuations).toBe(0);
	});

	test("checkpoints reject only consecutive duplicates; duplicate opRefs are rejected", () => {
		// Git SHAs have no chronological lexical order: a rebase moves HEAD to a
		// sha that sorts LOWER, and that history is still valid durable state.
		const rebased = JSON.parse(JSON.stringify(record()));
		rebased.checkpoints = [
			{ sha: "b".repeat(40), createdAt: NOW.toISOString() },
			{ sha: "a".repeat(40), createdAt: NOW.toISOString() },
		];
		const parsed = parseLaneJobRecord(JSON.stringify(rebased));
		expect(parsed.checkpoints).toHaveLength(2);

		const repeated = JSON.parse(JSON.stringify(record()));
		repeated.checkpoints = [
			{ sha: "a".repeat(40), createdAt: NOW.toISOString() },
			{ sha: "a".repeat(40), createdAt: NOW.toISOString() },
		];
		expect(() => parseLaneJobRecord(JSON.stringify(repeated))).toThrow(/repeats the previous sha/);

		const shortSha = JSON.parse(JSON.stringify(record()));
		shortSha.checkpoints = [{ sha: "abc123", createdAt: NOW.toISOString() }];
		expect(() => parseLaneJobRecord(JSON.stringify(shortSha))).toThrow(/full commit sha/);

		const closed = { ...attempt(), endedAt: NOW.toISOString(), endState: "completed" };
		const dupes = JSON.parse(JSON.stringify(record()));
		dupes.attempts = [closed, { ...closed }];
		expect(() => parseLaneJobRecord(JSON.stringify(dupes))).toThrow(/duplicate attempt opRef/);

		const openNotLast = JSON.parse(JSON.stringify(record()));
		openNotLast.attempts = [attempt(), { ...closed }];
		expect(() => parseLaneJobRecord(JSON.stringify(openNotLast))).toThrow(/open but not the last/);

		const halfClosed = JSON.parse(JSON.stringify(record()));
		halfClosed.attempts = [{ ...attempt(), endedAt: NOW.toISOString() }];
		expect(() => parseLaneJobRecord(JSON.stringify(halfClosed))).toThrow(/together/);
	});

	test("fail-closed parse: missing v1 sections are schema violations, not empty defaults", () => {
		for (const field of ["sessions", "attempts", "checkpoints", "escalations"]) {
			const stripped = JSON.parse(JSON.stringify(record()));
			delete stripped[field];
			expect(() => parseLaneJobRecord(JSON.stringify(stripped)), field).toThrow(LaneJobError);
		}
		const noCounter = JSON.parse(JSON.stringify(record()));
		delete noCounter.stalledContinuations;
		expect(() => parseLaneJobRecord(JSON.stringify(noCounter))).toThrow(/stalledContinuations/);
		const badEndState = JSON.parse(JSON.stringify({ ...record(), attempts: [{ ...attempt(), endState: "vibes" }] }));
		expect(() => parseLaneJobRecord(JSON.stringify(badEndState))).toThrow(/endState/);
	});
});

describe("repository-first reconciliation: commits are the progress signal", () => {
	test("HEAD move appends a checkpoint even when the reply body is empty", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: new Date(NOW.getTime() + 1_800_000).toISOString(),
		});
		current = applyReconciliation({
			record: current,
			repository: repo({ headSha: "c".repeat(40) }),
			classification: "progressed",
		});
		expect(current.checkpoints).toHaveLength(1);
		expect(current.checkpoints[0]).toEqual({ sha: "c".repeat(40), createdAt: NOW.toISOString() });
	});

	test("#9 regression: summary.completed on a deadline-killed op is not success anywhere", () => {
		// The measured shape from issue #9: {"status":"failed","summary":{"completed":true}}.
		// Nothing in this module reads summaryCompleted, and the projection is
		// attempt_ended, not completed.
		const projected = projectOpState(deadlineKillBody.status);
		expect(projected).not.toBe("completed");
		expect(projectOpState({ status: "failed" })).not.toBe("completed");
	});

	test("evidence classes reuse #9's exact vocabulary", () => {
		expect(classifyWorkEvidence(repo({ headSha: "d".repeat(40) }))).toBe("work_committed_report_lost");
		expect(classifyWorkEvidence(repo({ dirtyFiles: 18 }))).toBe("work_in_progress_uncommitted");
		expect(classifyWorkEvidence(repo())).toBe("no_work_produced");
	});

	test("committed work outranks the lost report: evidence stays work_committed_report_lost", () => {
		// The four #9 lanes: op died at exactly 1800s with commits landed.
		// Repository first: classification does not consult op status at all.
		const classification = classifyWorkEvidence(repo({ headSha: `9b2be0f${"0".repeat(33)}` }));
		expect(classification).toBe("work_committed_report_lost");
	});
});

describe("attempts: duplicate prevention and one deterministic continuation path", () => {
	test("appendAttempt refuses a repeated opRef and a second open attempt", () => {
		let current = appendAttempt(record(), attempt());
		expect(() => appendAttempt(current, attempt())).toThrow(/duplicate|already exists/i);
		// A second OPEN op-ref while one is still running is how a restart mints
		// duplicate work - refused; only a closed attempt allows the next.
		expect(() => appendAttempt(current, attempt({ opRef: "gw-lanejob-01hq00000001" }))).toThrow(/still open/);
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: NOW.toISOString(),
		});
		current = appendAttempt(current, attempt({ opRef: "gw-lanejob-01hq00000001" }));
		expect(current.attempts).toHaveLength(2);
		expect(current.sessions).toEqual([SESSION]);
		expect(current.state).toBe("running");
	});

	test("appendAttempt refuses a lane whose worktree deletion is still in flight", () => {
		// Intent plus deletion marker is what reclamation persists before recursive
		// removal; clearing only the intent would leave a record that cannot parse.
		const closed = closeAttempt({
			record: appendAttempt(record(), attempt()),
			opRef: attempt().opRef,
			endState: "attempt_ended",
			endedAt: NOW.toISOString(),
		});
		const intent = {
			...closed,
			reclaimIntentAt: NOW.toISOString(),
			reclaimIntentState: closed.state,
			reclaimIntentUpdatedAt: closed.updatedAt,
			reclaimHeadSha: "a".repeat(40),
		};
		// Before the destructive phase the intent is a recoverable snapshot: a resume
		// that restored the checkout drops it and still yields a parseable record.
		const intentOnly = parseLaneJobRecord(JSON.stringify(intent));
		const resumed = appendAttempt(intentOnly, attempt({ opRef: "gw-lanejob-01hq00000001" }));
		expect(resumed.reclaimIntentAt).toBeUndefined();
		expect(resumed.reclaimHeadSha).toBeUndefined();
		expect(parseLaneJobRecord(JSON.stringify(resumed))).toEqual(resumed);
		// Mid-deletion the checkout is not trustworthy and the marker is inseparable
		// from its intent, so opening an attempt fails closed instead of rewriting it.
		const deleting = parseLaneJobRecord(JSON.stringify({ ...intent, reclaimDeletingAt: NOW.toISOString() }));
		expect(() => appendAttempt(deleting, attempt({ opRef: "gw-lanejob-01hq00000001" }))).toThrow(/deletion/);
		expect(parseLaneJobRecord(JSON.stringify(deleting))).toEqual(deleting);
	});

	test("closeAttempt records the deadline kill as an attempt end, not job failure", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: new Date(NOW.getTime() + 60_000).toISOString(),
		});
		expect(current.attempts[0].errorCode).toBe("prompt_deadline_exceeded");
		expect(current.attempts[0].endedAt).toBeDefined();
		expect(current.state).toBe("attempt_ended");
	});

	test("closeAttempt keeps an ordinary failure on operator hold and continuation cannot resume it", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "failed",
			errorCode: "provider_overloaded",
			endedAt: NOW.toISOString(),
		});
		expect(current.state).toBe("awaiting_operator");
		expect(current.attempts[0]?.endState).toBe("failed");
		expect(planContinuation(planInput({ record: current, latestAttempt: current.attempts[0] })).action).toBe(
			"hold_for_operator",
		);
	});

	test("closeAttempt rejects double-close and unknown attempts", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		expect(() =>
			closeAttempt({ record: current, opRef: attempt().opRef, endState: "completed", endedAt: NOW.toISOString() }),
		).toThrow(/already closed/);
		expect(() =>
			closeAttempt({ record: record(), opRef: "gw-nope-01hq", endState: "completed", endedAt: NOW.toISOString() }),
		).toThrow(/does not exist/);
	});

	test("an uncertain close forces awaiting_operator with an escalation trail", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "terminal_uncertain",
			endedAt: NOW.toISOString(),
		});
		expect(current.state).toBe("awaiting_operator");
		expect(current.escalations.some((entry) => entry.includes(attempt().opRef))).toBe(true);
	});
});

describe("continuation planning: bounded, deterministic, operator holds preserved", () => {
	test("live session + ended attempt -> continue_same_session with a fresh op-ref (one path)", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: NOW.toISOString(),
		});
		const decision = planContinuation(planInput({ record: current, latestAttempt: current.attempts[0] }));
		expect(decision.action).toBe("continue_same_session");
		if (decision.action === "continue_same_session") {
			expect(decision.opRefPolicy).toBe("fresh_op_ref_required");
		}
	});

	test("active turn wins over continuation: observe", () => {
		// The stored truth for an active turn is an attempt with no recorded end;
		// the planner must read that, not a synthesized running projection.
		const current = appendAttempt(record(), attempt());
		const decision = planContinuation(planInput({ record: current, latestAttempt: null }));
		expect(decision.action).toBe("observe");
	});

	test("deleted session needs operator sign-off; unverified authority fails closed", () => {
		expect(planContinuation(planInput({ session: { live: false, deleted: true, locatorMatches: true } })).action).toBe(
			"hold_for_operator",
		);
		expect(
			planContinuation(planInput({ session: { live: false, deleted: false, locatorMatches: false } })).action,
		).toBe("hold_for_operator");
		expect(
			planContinuation(planInput({ session: { live: true, deleted: false, locatorMatches: true, ambiguous: true } }))
				.action,
		).toBe("hold_for_operator");
	});

	test("non-live saved session whose last attempt ended routes to broker resume", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		const decision = planContinuation(
			planInput({
				record: current,
				latestAttempt: current.attempts[0],
				session: { live: false, deleted: false, locatorMatches: true },
			}),
		);
		expect(decision.action).toBe("resume_session");
	});

	test("stalled continuations trip the bound into a hold - no runaway resume loops", () => {
		let current = appendAttempt(record(), attempt());
		current = closeAttempt({
			record: current,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			endedAt: NOW.toISOString(),
		});
		// Three continuations without any HEAD move...
		for (let index = 0; index < MAX_STALLED_CONTINUATIONS; index += 1) {
			current = applyReconciliation({
				record: current,
				repository: repo({ headSha: "f".repeat(40), observedAt: NOW.toISOString() }),
				classification: "progressed",
			});
			// First application records f*40 as checkpoint; later ones see no NEW head.
			current = applyReconciliation({
				record: current,
				repository: repo({ headSha: "f".repeat(40) }),
				classification: "stalled",
			});
		}
		// ...then the budget gate closes further automation.
		for (let more = 0; more < 3; more += 1) {
			current = applyReconciliation({
				record: current,
				repository: repo({ headSha: "f".repeat(40) }),
				classification: "stalled",
			});
		}
		expect(current.stalledContinuations).toBe(MAX_STALLED_CONTINUATIONS);
		const decision = planContinuation(
			planInput({
				record: current,
				latestAttempt: current.attempts[0],
				repository: repo({ headSha: "f".repeat(40) }),
			}),
		);
		expect(decision.action).toBe("hold_for_operator");
		expect(decision.reason).toMatch(/budget exhausted|no HEAD move/);
	});

	test("done / aborted jobs hold instead of continuing", () => {
		const donePlan = planContinuation(planInput({ record: { ...record(), state: "done" } }));
		const abortedPlan = planContinuation(planInput({ record: { ...record(), state: "aborted" } }));
		expect(donePlan.reason).toMatch(/retirement/);
		expect(abortedPlan.reason).toMatch(/never auto-resumed/);
	});
});

describe("restart and recovery", () => {
	test("full cycle survives a controller restart via serialized state only", () => {
		// Turn 1: accept attempt, worker commits, op dies at deadline.
		let stored = appendAttempt(record(), attempt({ sessionId: SESSION_B }));
		stored = closeAttempt({
			record: stored,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: NOW.toISOString(),
		});
		stored = applyReconciliation({
			record: stored,
			repository: repo({ headSha: `1a2b3c${"4".repeat(34)}` }),
			classification: "progressed",
		});

		// Controller restarts: rebuild strictly from the durable JSON.
		const revived = parseLaneJobRecord(JSON.stringify(stored));
		expect(revived.checkpoints).toHaveLength(1);
		expect(revived.sessions).toEqual([SESSION, SESSION_B]);
		expect(revived.state).toBe("attempt_ended");

		// Evidence-based reconciliation after restart reads the repository FIRST.
		const evidence = classifyWorkEvidence(repo({ headSha: `1a2b3c${"4".repeat(34)}`, knownCheckpoints: [] }));
		expect(evidence).toBe("work_committed_report_lost");

		// Continuation: session B may be gone, but resume/recreate decisions stay one path.
		const decision = planContinuation(
			planInput({
				record: revived,
				latestAttempt: revived.attempts[0],
				session: { live: false, deleted: false, locatorMatches: true },
			}),
		);
		expect(decision.action).toBe("resume_session");
	});

	test("the memory-ops-reflections shape: commit lands AFTER terminal accounting closed", () => {
		let stored = appendAttempt(record(), attempt());
		stored = closeAttempt({
			record: stored,
			opRef: attempt().opRef,
			endState: "attempt_ended",
			errorCode: "prompt_deadline_exceeded",
			endedAt: NOW.toISOString(),
		});
		// Reconciliation runs later and finds the late commit: it becomes a checkpoint.
		stored = applyReconciliation({
			record: stored,
			repository: repo({ headSha: "e".repeat(40), observedAt: new Date(NOW.getTime() + 600_000).toISOString() }),
			classification: "progressed",
		});
		expect(stored.checkpoints[0].sha).toBe("e".repeat(40));
		expect(stored.stalledContinuations).toBe(0);
		// The next prompt may continue the same job - which is exactly how this
		// very slice was continued by its supervisor.
	});
});

describe("awaiting_checks cycle (#481)", () => {
	const HEAD = "c".repeat(40);
	function awaiting() {
		const closed = closeAttempt({
			record: appendAttempt(record(), attempt()),
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		return transitionToAwaitingChecks({ record: closed, at: NOW.toISOString(), prNumber: 7, headSha: HEAD });
	}

	test("the cycle persists PR, head, start and retries, and retries survive a re-steered attempt", () => {
		const parked = awaiting();
		expect(parked.state).toBe("awaiting_checks");
		expect(parseLaneJobRecord(JSON.stringify(parked))).toEqual(parked);
		const resteered = appendAttempt(recordChecksRetry(parked, NOW.toISOString()), attempt({ opRef: "gw-lanejob-02" }));
		expect(resteered.state).toBe("running");
		const closed = closeAttempt({
			record: resteered,
			opRef: "gw-lanejob-02",
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		const reparked = transitionToAwaitingChecks({ record: closed, at: NOW.toISOString(), prNumber: 7, headSha: HEAD });
		expect(reparked.awaitingChecks?.retries).toBe(1);
	});

	test("a lookup-pending cycle can bind its PR later without resetting the deadline", () => {
		const closed = closeAttempt({
			record: appendAttempt(record(), attempt()),
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: NOW.toISOString(),
		});
		const startedAt = NOW.toISOString();
		const discovering = transitionToAwaitingChecks({
			record: closed,
			at: startedAt,
			prNumber: null,
			headSha: HEAD,
		});
		const discovered = transitionToAwaitingChecks({
			record: discovering,
			at: new Date(NOW.getTime() + 60_000).toISOString(),
			prNumber: 7,
			headSha: HEAD,
		});
		expect(parseLaneJobRecord(JSON.stringify(discovering))).toEqual(discovering);
		expect(discovered.awaitingChecks).toEqual({ prNumber: 7, headSha: HEAD, since: startedAt, retries: 0 });
	});

	test("settling closes the cycle: passed is done with its green SHA, failed holds, ended is continuable", () => {
		const at = NOW.toISOString();
		const passed = settleAwaitingChecks(awaiting(), at, { kind: "passed" });
		expect(passed).toMatchObject({ state: "done", doneHeadSha: HEAD });
		expect(parseLaneJobRecord(JSON.stringify(passed))).toEqual(passed);
		const failed = settleAwaitingChecks(awaiting(), at, { kind: "failed", reason: "checks=red(lint)" });
		expect(failed.state).toBe("awaiting_operator");
		expect(failed.doneHeadSha).toBeUndefined();
		expect(failed.escalations.at(-1)).toBe(`${at} awaiting_checks failed: checks=red(lint)`);
		const ended = settleAwaitingChecks(awaiting(), at, { kind: "ended", reason: "timeout" });
		expect(ended.state).toBe("attempt_ended");
		expect(ended.doneHeadSha).toBeUndefined();
		for (const settled of [failed, ended]) expect(settled.awaitingChecks).toBeUndefined();
		expect(() => parseLaneJobRecord(JSON.stringify({ ...passed, doneHeadSha: "not-a-sha" }))).toThrow(/doneHeadSha/);
	});

	test("continuation planning holds an awaiting_checks record until the cycle settles", () => {
		const parked = awaiting();
		const decision = planContinuation(planInput({ record: parked, latestAttempt: parked.attempts[0] }));
		expect(decision.action).toBe("hold_for_operator");
		expect(decision.reason).toMatch(/checks are still pending/);
	});

	test("a re-steer counted after its attempt started keeps the checks cycle", () => {
		const parked = awaiting();
		const running = appendAttempt(parked, attempt({ opRef: "gw-lanejob-02" }));
		expect(running.state).toBe("running");
		const counted = recordChecksRetry(running, NOW.toISOString());
		expect(counted.state).toBe("running");
		expect(counted.awaitingChecks?.retries).toBe(1);
		expect(counted.awaitingChecks?.since).toBe(parked.awaitingChecks?.since);
	});

	test("an awaiting_checks record without its cycle, or with a corrupt one, fails closed", () => {
		const { awaitingChecks: _, ...missing } = awaiting();
		expect(() => parseLaneJobRecord(JSON.stringify(missing))).toThrow(/awaitingChecks/);
		const corrupt = { ...awaiting(), awaitingChecks: { ...awaiting().awaitingChecks, retries: -1 } };
		expect(() => parseLaneJobRecord(JSON.stringify(corrupt))).toThrow(/retries/);
		expect(() => recordChecksRetry(record(), NOW.toISOString())).toThrow(LaneJobError);
	});
});

describe("completion-check cycle", () => {
	const at = NOW.toISOString();
	function ended() {
		return closeAttempt({
			record: appendAttempt(record(), attempt()),
			opRef: attempt().opRef,
			endState: "completed",
			endedAt: at,
		});
	}

	test("a record without the cycle parses as before, and the cycle round-trips", () => {
		const plain = ended();
		expect(plain.completionCheck).toBeUndefined();
		expect(parseLaneJobRecord(JSON.stringify(plain))).toEqual(plain);
		expect("completionCheck" in parseLaneJobRecord(JSON.stringify(plain))).toBe(false);

		const owed = recordCompletionResteer(plain, at, attempt().opRef);
		expect(owed.state).toBe("attempt_ended");
		expect(owed.completionCheck).toEqual({ retries: 1, pendingResteer: { opRef: attempt().opRef, at } });
		expect(parseLaneJobRecord(JSON.stringify(owed))).toEqual(owed);
	});

	test("preparing an attempt preserves the owed re-steer and spent budget", () => {
		const owed = recordCompletionResteer(ended(), at, attempt().opRef);
		const reopened = appendAttempt(owed, attempt({ opRef: "gw-lanejob-02" }));
		expect(reopened.state).toBe("running");
		expect(reopened.completionCheck).toEqual(owed.completionCheck);
		expect(parseLaneJobRecord(JSON.stringify(reopened))).toEqual(reopened);

		const failedAgain = recordCompletionResteer(
			closeAttempt({ record: reopened, opRef: "gw-lanejob-02", endState: "completed", endedAt: at }),
			at,
			"gw-lanejob-02",
		);
		expect(failedAgain.completionCheck).toEqual({ retries: 2, pendingResteer: { opRef: "gw-lanejob-02", at } });
		expect(clearCompletionCheck(failedAgain).completionCheck).toBeUndefined();
		expect(clearCompletionCheck(ended())).toEqual(ended());
	});

	test("abandoning an owed re-steer ends both cycles, stays continuable and leaves a trail", () => {
		const parked = transitionToAwaitingChecks({ record: ended(), at, prNumber: 7, headSha: "c".repeat(40) });
		const resteered = closeAttempt({
			record: appendAttempt(recordChecksRetry(parked, at), attempt({ opRef: "gw-lanejob-02" })),
			opRef: "gw-lanejob-02",
			endState: "completed",
			endedAt: at,
		});
		const owed = recordCompletionResteer(resteered, at, "gw-lanejob-02");
		expect(owed.awaitingChecks?.retries).toBe(1);

		const abandoned = abandonCompletionResteer(owed, at);
		expect(abandoned.state).toBe("attempt_ended");
		expect(abandoned.completionCheck).toBeUndefined();
		expect(abandoned.awaitingChecks).toBeUndefined();
		expect(abandoned.escalations.at(-1)).toBe(
			`${at} completion check re-steer failed: no attempt followed gw-lanejob-02`,
		);
		expect(parseLaneJobRecord(JSON.stringify(abandoned))).toEqual(abandoned);
		expect(() => abandonCompletionResteer(ended(), at)).toThrow(LaneJobError);
	});

	test("a corrupt cycle fails closed", () => {
		const owed = recordCompletionResteer(ended(), at, attempt().opRef);
		const corrupt = (completionCheck: unknown) => () =>
			parseLaneJobRecord(JSON.stringify({ ...owed, completionCheck }));
		expect(corrupt("yes")).toThrow(/completionCheck/);
		expect(corrupt({ retries: -1 })).toThrow(/completionCheck\.retries/);
		expect(corrupt({ retries: 1, pendingResteer: "yes" })).toThrow(/pendingResteer/);
		expect(corrupt({ retries: 1, pendingResteer: { opRef: attempt().opRef, at: "yesterday" } })).toThrow(
			/pendingResteer\.at/,
		);
		expect(corrupt({ retries: 1, pendingResteer: { opRef: "", at } })).toThrow();
	});
});
