import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, link, lstat, mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { ProtocolError } from "@gajae-gateway/protocol";
import {
	appendAttempt,
	closeAttempt,
	createLaneJobRecord,
	type LaneJobRecord,
	newOpRef,
	parseLaneJobRecord,
} from "@gajae-gateway/subsession";
import { renderCycle } from "../../cli/src/main";
import { parseConfigFile } from "../src/config";
import { RuntimeCycleProjector } from "../src/ops/cycle";
import {
	fileBlobOid,
	LaneGovernor,
	laneJobIdentity,
	managedLaneBranchName,
	managedLaneRepositoryPath,
	managedLaneWorktreePath,
	ReclaimWorktreeBudget,
} from "../src/orchestrator/lane-governor";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { Store } from "../src/store";
import { ScriptedSessionPort } from "./session-port.fake";

const NOW = Date.parse("2026-11-17T12:00:00.000Z");
const SESSION_ID = "0f1e2d3c-4b5a-4678-8796-a5b4c3d2e1f0";
const DAY = 24 * 60 * 60_000;

/** Test-only git environment: host CI runners have no committer identity and may sign commits. */
const TEST_GIT_ENV = {
	...process.env,
	GIT_AUTHOR_NAME: "Lane Reclaimer Test",
	GIT_AUTHOR_EMAIL: "lane-reclaimer@example.test",
	GIT_COMMITTER_NAME: "Lane Reclaimer Test",
	GIT_COMMITTER_EMAIL: "lane-reclaimer@example.test",
	GIT_CONFIG_GLOBAL: "/dev/null",
	GIT_CONFIG_NOSYSTEM: "1",
};

function git(args: readonly string[], cwd?: string): string {
	const result = Bun.spawnSync(["git", ...args], {
		...(cwd === undefined ? {} : { cwd }),
		env: TEST_GIT_ENV,
		stdout: "pipe",
		stderr: "pipe",
	});
	const stdout = result.stdout.toString();
	if (result.exitCode !== 0) throw new Error(`git ${args.join(" ")} failed: ${result.stderr.toString()}`);
	return stdout;
}

/**
 * Configures the upstream's default branch symbol so the merged signal can
 * fetch the base as `+HEAD:...` (simulates any integration base, `dev` or
 * `main`, without hardcoding a branch name in production code).
 */
function setUpstreamDefaultBranch(paths: Awaited<ReturnType<typeof managedWorktree>>): void {
	git(["symbolic-ref", "HEAD", "refs/heads/main"], upstreamOf(paths));
}

/** Move a base branch forward with an unrelated commit and refresh the lane repo's tracking refs. */
async function advanceBaseWithUnrelatedCommit(
	paths: Awaited<ReturnType<typeof managedWorktree>>,
	baseBranch = "main",
): Promise<void> {
	const upstream = upstreamOf(paths);
	const tempDir = await mkdtemp(join(tmpdir(), "temp-base-advance-"));
	try {
		git(["clone", "--quiet", "--shared", upstream, tempDir]);
		git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
		git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
		await writeFile(join(tempDir, "base-only.txt"), "unrelated base work\n");
		git(["add", "base-only.txt"], tempDir);
		git(["commit", "-m", "unrelated base work"], tempDir);
		git(["push", "--quiet", "origin", `HEAD:refs/heads/${baseBranch}`], tempDir);
	} finally {
		await rm(tempDir, { recursive: true, force: true });
	}
	git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
}

/** Squash-merge the lane branch onto a named base branch and delete the remote lane branch. */
async function squashMergeLaneToBase(
	paths: Awaited<ReturnType<typeof managedWorktree>>,
	baseBranch = "main",
): Promise<void> {
	const upstream = upstreamOf(paths);
	const tempDir = await mkdtemp(join(tmpdir(), "temp-squash-merge-"));
	try {
		git(["clone", "--quiet", "--shared", upstream, tempDir]);
		git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
		git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], tempDir);
		git(["checkout", "-q", "-B", "squash-merge", `origin/${baseBranch}`], tempDir);
		git(["merge", "--squash", "--quiet", `origin/${paths.branch}`], tempDir);
		git(["commit", "-m", `Squash-merge ${paths.branch} onto the integration base`], tempDir);
		git(["push", "--quiet", "origin", `HEAD:refs/heads/${baseBranch}`], tempDir);
	} finally {
		await rm(tempDir, { recursive: true, force: true });
	}
	gitAllow(["push", "origin", "--delete", paths.branch], paths.worktreePath);
	git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
}

/** Cherry-pick each lane commit onto the base one-by-one (rebase merge) and delete the remote lane branch. */
async function rebaseMergeLaneToBase(paths: Awaited<ReturnType<typeof managedWorktree>>): Promise<void> {
	const upstream = upstreamOf(paths);
	const tempDir = await mkdtemp(join(tmpdir(), "temp-rebase-merge-"));
	try {
		git(["clone", "--quiet", "--shared", upstream, tempDir]);
		git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
		git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], tempDir);
		git(["checkout", "-q", "-B", "rebase-merge", "origin/main"], tempDir);
		git(["cherry-pick", `origin/main...origin/${paths.branch}`, "--right-only"], tempDir);
		git(["push", "--quiet", "origin", "HEAD:refs/heads/main"], tempDir);
	} finally {
		await rm(tempDir, { recursive: true, force: true });
	}
	gitAllow(["push", "origin", "--delete", paths.branch], paths.worktreePath);
	git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
}

/** Fire-and-report git call for fixtures that intentionally drive git into a failure state. */
function gitAllow(args: readonly string[], cwd?: string): { exitCode: number; stdout: string; stderr: string } {
	const result = Bun.spawnSync(["git", ...args], {
		...(cwd === undefined ? {} : { cwd }),
		env: TEST_GIT_ENV,
		stdout: "pipe",
		stderr: "pipe",
	});
	return {
		exitCode: result.exitCode,
		stdout: result.stdout.toString(),
		stderr: result.stderr.toString(),
	};
}

/** The upstream path a fixture lane pushes to (the seed's origin remote). */
function upstreamOf(paths: Awaited<ReturnType<typeof managedWorktree>>): string {
	return gitAllow(["config", "remote.origin.url"], paths.worktreePath).stdout.trim();
}

async function fixture(options: Partial<ConstructorParameters<typeof LaneGovernor>[0]> = {}) {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-reclaimer-"));
	const laneRoot = join(directory, "home");
	await mkdir(join(laneRoot, "repositories"), { recursive: true });
	await mkdir(join(laneRoot, "lanes"), { recursive: true });
	const serviceDirectory = join(directory, "service");
	await mkdir(serviceDirectory);
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const logs: string[] = [];
	const sessionPort = new ScriptedSessionPort();
	// Default fixture lanes have a proven-exited session host and an OS-enforced
	// containment proof; authoring tests override these to model live hosts,
	// lingering writers, or unproven containment.
	sessionPort.setHostExited(SESSION_ID, true);
	sessionPort.setHostWritersContainmentProven(SESSION_ID, true);
	const governor = new LaneGovernor({
		database,
		sessionPort,
		laneRoot,
		serviceDirectory,
		now: () => NOW,
		log: (line) => logs.push(line),
		...options,
	});
	return {
		directory,
		laneRoot,
		serviceDirectory,
		database,
		logs,
		sessionPort,
		governor,
		close: async () => {
			await governor.stop();
			database.close();
			await rm(directory, { recursive: true, force: true });
		},
	};
}

async function managedWorktree(
	f: Awaited<ReturnType<typeof fixture>>,
	name: string,
	options: { readonly baseBranch?: string; readonly integrationRef?: string } = {},
) {
	const upstream = join(f.directory, `upstream-${name}.git`);
	const seed = join(f.directory, `seed-${name}`);
	const repositoryPath = managedLaneRepositoryPath(f.laneRoot, name);
	const worktreePath = managedLaneWorktreePath(f.laneRoot, name);
	await mkdir(seed);
	git(["init", "--bare", upstream]);
	git(["init", "--initial-branch=main"], seed);
	git(["config", "user.name", "Lane Reclaimer Test"], seed);
	git(["config", "user.email", "lane-reclaimer@example.test"], seed);
	await writeFile(join(seed, "README.md"), "seed\n");
	git(["add", "README.md"], seed);
	git(["commit", "-m", "seed"], seed);
	git(["remote", "add", "origin", upstream], seed);
	if (options.baseBranch !== undefined) git(["branch", options.baseBranch, "refs/heads/main"], seed);
	git(["push", "-u", "origin", options.baseBranch ?? "main"], seed);
	// A hosting provider points the bare upstream's HEAD at its default branch;
	// do the same so the lane repository's bare clone records `origin/HEAD`.
	git(["symbolic-ref", "HEAD", `refs/heads/${options.baseBranch ?? "main"}`], upstream);
	git(["clone", "--bare", upstream, repositoryPath]);
	git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], repositoryPath);
	git(["config", "user.name", "Lane Reclaimer Test"], repositoryPath);
	git(["config", "user.email", "lane-reclaimer@example.test"], repositoryPath);
	const branch = managedLaneBranchName(name);
	const worktreeBase = `refs/remotes/origin/${options.baseBranch ?? "main"}`;
	git(["worktree", "add", "-b", branch, worktreePath, worktreeBase], repositoryPath);
	const baselineSha = git(["rev-parse", worktreeBase], repositoryPath).trim();
	return {
		upstream,
		repositoryPath,
		worktreePath,
		branch,
		baselineSha,
		// The branch `work.start` would have recorded as the lane's integration
		// ref; absent for SHA/tag bases.
		integrationRef: options.baseBranch ?? (options.integrationRef === undefined ? "main" : undefined),
	};
}

function persistJob(
	database: Store,
	name: string,
	paths: Awaited<ReturnType<typeof managedWorktree>>,
	state: "done" | "attempt_ended" | "awaiting_operator" | "running",
	updatedAt: number,
	options: {
		readonly baselineSha?: string;
		readonly integrationRef?: string | false;
		readonly doneHeadSha?: string | false;
	} = {},
): LaneJobRecord {
	const identity = laneJobIdentity(name);
	const updatedAtIso = new Date(updatedAt).toISOString();
	// `false` forces a legacy record with no integration ref (SHA/tag base or
	// pre-#834 record); default records the branch the worktree was created from.
	const integrationRef =
		options.integrationRef === false ? undefined : (options.integrationRef ?? paths.integrationRef);
	let record = createLaneJobRecord({
		jobId: identity.jobId,
		sessionId: SESSION_ID,
		branch: paths.branch,
		worktreePath: paths.worktreePath,
		repository: paths.upstream,
		integrationUrl: paths.upstream,
		repositoryPath: paths.repositoryPath,
		baselineSha: options.baselineSha ?? paths.baselineSha,
		now: () => new Date(updatedAt),
		...(integrationRef !== undefined ? { integrationRef } : {}),
	});
	if (state === "attempt_ended" || state === "awaiting_operator" || state === "running") {
		const opRef = newOpRef(`reclaimer-${name}`);
		record = appendAttempt(record, {
			opRef,
			sessionId: SESSION_ID,
			startedAt: new Date(updatedAt - 60_000).toISOString(),
		});
		if (state === "attempt_ended" || state === "awaiting_operator")
			record = closeAttempt({
				record,
				opRef,
				endState: state === "attempt_ended" ? "attempt_ended" : "terminal_uncertain",
				endedAt: updatedAtIso,
			});
	}
	record = { ...record, state, updatedAt: updatedAtIso };
	if (state === "done" && options.doneHeadSha !== false) {
		const doneHeadSha = options.doneHeadSha ?? git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		record = { ...record, doneHeadSha };
	}
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: record.jobId,
			laneKey: identity.laneKey,
			state: record.state,
			createdAt: record.createdAt,
			updatedAt: record.updatedAt,
			lane: record.lane,
			json: JSON.stringify(record),
		}),
	);
	return record;
}

function savedJob(database: Store, name: string): LaneJobRecord {
	const json = database.work.laneJobJson(laneJobIdentity(name).jobId);
	if (json === undefined) throw new Error(`missing lane job ${name}`);
	return parseLaneJobRecord(json);
}

function saveJob(database: Store, name: string, record: LaneJobRecord): LaneJobRecord {
	const identity = laneJobIdentity(name);
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: record.jobId,
			laneKey: identity.laneKey,
			state: record.state,
			createdAt: record.createdAt,
			updatedAt: record.updatedAt,
			lane: record.lane,
			json: JSON.stringify(record),
		}),
	);
	return record;
}

function rewriteSavedJobJson(
	database: Store,
	name: string,
	rewrite: (raw: Record<string, unknown>) => void,
): LaneJobRecord {
	const identity = laneJobIdentity(name);
	const json = database.work.laneJobJson(identity.jobId);
	if (json === undefined) throw new Error(`missing lane job ${name}`);
	const raw = JSON.parse(json) as Record<string, unknown>;
	rewrite(raw);
	const updatedJson = JSON.stringify(raw);
	const record = parseLaneJobRecord(updatedJson);
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: record.jobId,
			laneKey: identity.laneKey,
			state: record.state,
			createdAt: record.createdAt,
			updatedAt: record.updatedAt,
			lane: record.lane,
			json: updatedJson,
		}),
	);
	return record;
}

async function addCommit(worktreePath: string, message: string): Promise<void> {
	await writeFile(join(worktreePath, `${message.replaceAll(" ", "-")}.txt`), `${message}\n`);
	git(["add", "-A"], worktreePath);
	git(["commit", "-m", message], worktreePath);
}

async function pushHead(paths: Awaited<ReturnType<typeof managedWorktree>>): Promise<void> {
	git(["push", "origin", `HEAD:refs/heads/${paths.branch}`], paths.worktreePath);
	git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
}

async function addInitializedSubmodule(
	f: Awaited<ReturnType<typeof fixture>>,
	paths: Awaited<ReturnType<typeof managedWorktree>>,
	name: string,
): Promise<string> {
	const subSrc = join(f.directory, `sub-src-${name}`);
	await mkdir(subSrc, { recursive: true });
	git(["init", "--initial-branch=main"], subSrc);
	git(["config", "user.name", "Lane Reclaimer Test"], subSrc);
	git(["config", "user.email", "lane-reclaimer@example.test"], subSrc);
	await writeFile(join(subSrc, "keep.txt"), "sub keep\n");
	git(["add", "keep.txt"], subSrc);
	git(["commit", "-q", "-m", "sub initial"], subSrc);
	git(["-c", "protocol.file.allow=always", "submodule", "add", "-q", subSrc, "mods/sub"], paths.worktreePath);
	git(["-c", "protocol.file.allow=always", "submodule", "update", "--init", "-q"], paths.worktreePath);
	git(["commit", "-q", "-m", "add initialized submodule"], paths.worktreePath);
	return join(paths.worktreePath, "mods", "sub");
}

async function crashReclaimAfterWorktreeRemove(
	f: Awaited<ReturnType<typeof fixture>>,
	paths: Awaited<ReturnType<typeof managedWorktree>>,
	label: string,
): Promise<void> {
	const originalPath = process.env.PATH;
	const realGit = Bun.which("git");
	if (realGit === null) throw new Error("git is unavailable");
	const wrapperDirectory = join(f.directory, `git-reclaim-crash-wrapper-${label}`);
	await mkdir(wrapperDirectory);
	const quotedTarget = paths.worktreePath.replaceAll("'", "'\\''");
	const quotedGit = realGit.replaceAll("'", "'\\''");
	const wrapper = join(wrapperDirectory, "git");
	await writeFile(
		wrapper,
		`#!/bin/sh\nis_remove=0\ntarget=""\nprevious=""\nfor argument in "$@"; do\n  if [ "$previous" = "worktree" ] && [ "$argument" = "remove" ]; then is_remove=1; fi\n  if [ "$previous" = "--" ]; then target="$argument"; fi\n  previous="$argument"\ndone\nif [ "$is_remove" = "1" ] && [ "$target" = '${quotedTarget}' ]; then\n  '${quotedGit}' "$@"\n  status=$?\n  kill -9 "$PPID"\n  exit "$status"\nfi\nexec '${quotedGit}' "$@"\n`,
	);
	await chmod(wrapper, 0o755);
	const childScript = join(f.directory, `reclaim-crash-${label}.ts`);
	const storeModule = pathToFileURL(join(import.meta.dir, "../src/store/index.ts")).href;
	const governorModule = pathToFileURL(join(import.meta.dir, "../src/orchestrator/lane-governor.ts")).href;
	const portModule = pathToFileURL(join(import.meta.dir, "session-port.fake.ts")).href;
	await writeFile(
		childScript,
		[
			`const { Store } = await import(${JSON.stringify(storeModule)});`,
			`const { LaneGovernor } = await import(${JSON.stringify(governorModule)});`,
			`const { ScriptedSessionPort } = await import(${JSON.stringify(portModule)});`,
			`const database = await Store.open(process.env.GJC_TEST_DB);`,
			`const port = new ScriptedSessionPort();`,
			`port.setHostExited(${JSON.stringify(SESSION_ID)}, true);`,
			`port.setHostWritersContainmentProven(${JSON.stringify(SESSION_ID)}, true);`,
			`const governor = new LaneGovernor({ database, sessionPort: port, laneRoot: process.env.GJC_TEST_LANE_ROOT, serviceDirectory: process.env.GJC_TEST_SERVICE_DIR, now: () => Number(process.env.GJC_TEST_NOW), log: () => undefined });`,
			`try { await governor.reclaimTerminalWorktrees(Number(process.env.GJC_TEST_NOW)); } finally { await governor.stop(); database.close(); }`,
		].join("\n"),
	);
	try {
		process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
		const child = Bun.spawn([process.execPath, childScript], {
			cwd: f.directory,
			env: {
				...process.env,
				GJC_TEST_DB: join(f.directory, "gateway.sqlite"),
				GJC_TEST_LANE_ROOT: f.laneRoot,
				GJC_TEST_SERVICE_DIR: f.serviceDirectory,
				GJC_TEST_NOW: String(NOW),
			},
			stdout: "ignore",
			stderr: "ignore",
		});
		await child.exited;
	} finally {
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
	}
}

function reclaimAdminProofPathFor(worktreePath: string): string {
	return join(dirname(worktreePath), `.${basename(worktreePath)}.reclaim-admin`);
}

test("a done lane past its grace period is removed and marked reclaimed", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "done-old");
		persistJob(f.database, "done-old", paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		const job = savedJob(f.database, "done-old");
		expect(job).toMatchObject({ state: "done", reclaimedAt: new Date(NOW).toISOString() });
	} finally {
		await f.close();
	}
});

test("a reclaimed lane retires its session containment boundaries and retries leftovers", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "done-cgroup-cleanup");
		persistJob(f.database, "done-cgroup-cleanup", paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(savedJob(f.database, "done-cgroup-cleanup").reclaimedAt).toBe(new Date(NOW).toISOString());
		expect(f.sessionPort.releasedSessionContainment).toEqual([[SESSION_ID]]);
		// A crash after the durable mark leaves the boundaries for the next pass.
		f.sessionPort.releasedSessionContainment.length = 0;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(f.sessionPort.releasedSessionContainment).toEqual([[SESSION_ID]]);
	} finally {
		await f.close();
	}
});

test("registered quarantine in the deletion phase is unregistered and recovered instead of stranded", async () => {
	const f = await fixture();
	try {
		const name = "registered-deletion-phase";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rename(paths.worktreePath, quarantinePath);
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW - DAY).toISOString();
			raw.reclaimIntentState = "done";
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = head;
			raw.reclaimDeletingAt = new Date(NOW).toISOString();
		});
		expect(git(["worktree", "list", "--porcelain"], paths.repositoryPath)).toContain(paths.worktreePath);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
		expect(git(["worktree", "list", "--porcelain"], paths.repositoryPath)).not.toContain(paths.worktreePath);
	} finally {
		await f.close();
	}
});

test("interrupted recursive quarantine deletion resumes in the persisted deletion phase", async () => {
	const f = await fixture();
	try {
		const name = "partial-quarantine";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "keep.txt"), "keep me\n");
		await writeFile(join(paths.worktreePath, "already-deleted.txt"), "delete me\n");
		git(["add", "-A"], paths.worktreePath);
		git(["commit", "-q", "-m", "quarantine files"], paths.worktreePath);
		const head = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		const record = persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const quarantine = join(dirname(paths.worktreePath), `.${basename(paths.worktreePath)}.reclaim`);
		await rename(paths.worktreePath, quarantine);
		git(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		await rm(join(quarantine, "already-deleted.txt"));
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW).toISOString();
			raw.reclaimIntentState = "done";
			raw.reclaimIntentUpdatedAt = record.updatedAt;
			raw.reclaimHeadSha = head;
			raw.reclaimDeletingAt = new Date(NOW).toISOString();
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(quarantine)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
	} finally {
		await f.close();
	}
});

test("partial quarantine is retained without a persisted deletion phase", async () => {
	const f = await fixture();
	try {
		const name = "partial-no-phase";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "keep.txt"), "keep me\n");
		await writeFile(join(paths.worktreePath, "already-deleted.txt"), "delete me\n");
		git(["add", "-A"], paths.worktreePath);
		git(["commit", "-q", "-m", "quarantine files"], paths.worktreePath);
		const head = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		const record = persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const quarantine = join(dirname(paths.worktreePath), `.${basename(paths.worktreePath)}.reclaim`);
		await rename(paths.worktreePath, quarantine);
		git(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		await rm(join(quarantine, "already-deleted.txt"));
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW).toISOString();
			raw.reclaimIntentState = "done";
			raw.reclaimIntentUpdatedAt = record.updatedAt;
			raw.reclaimHeadSha = head;
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(quarantine)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
	} finally {
		await f.close();
	}
});

test("deletion-phase recovery still rejects a tampered surviving quarantine file", async () => {
	const f = await fixture();
	try {
		const name = "partial-tampered";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "keep.txt"), "keep me\n");
		await writeFile(join(paths.worktreePath, "already-deleted.txt"), "delete me\n");
		git(["add", "-A"], paths.worktreePath);
		git(["commit", "-q", "-m", "quarantine files"], paths.worktreePath);
		const head = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		const record = persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const quarantine = join(dirname(paths.worktreePath), `.${basename(paths.worktreePath)}.reclaim`);
		await rename(paths.worktreePath, quarantine);
		git(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		await rm(join(quarantine, "already-deleted.txt"));
		await writeFile(join(quarantine, "keep.txt"), "tampered\n");
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW).toISOString();
			raw.reclaimIntentState = "done";
			raw.reclaimIntentUpdatedAt = record.updatedAt;
			raw.reclaimHeadSha = head;
			raw.reclaimDeletingAt = new Date(NOW).toISOString();
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(quarantine)).toBe(true);
		expect(await readFile(join(quarantine, "keep.txt"), "utf8")).toBe("tampered\n");
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
	} finally {
		await f.close();
	}
});

for (const state of ["done", "attempt_ended"] as const) {
	test(`an ignored-only stale ${state} lane is retained without deleting local files`, async () => {
		const f = await fixture();
		try {
			const name = `ignored-${state}`;
			const paths = await managedWorktree(f, name);
			await writeFile(join(paths.repositoryPath, "info", "exclude"), "local-cache/\n");
			await mkdir(join(paths.worktreePath, "local-cache"));
			const ignoredPath = join(paths.worktreePath, "local-cache", "result.txt");
			await writeFile(ignoredPath, "local results must survive\n");
			expect(git(["status", "--porcelain", "--untracked-files=all"], paths.worktreePath)).toBe("");
			expect(git(["ls-files", "--others", "--ignored", "--exclude-standard"], paths.worktreePath)).toBe(
				"local-cache/result.txt\n",
			);
			persistJob(f.database, name, paths, state, NOW - 8 * DAY);
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(await readFile(ignoredPath, "utf8")).toBe("local results must survive\n");
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			expect(git(["worktree", "list", "--porcelain"], paths.repositoryPath)).toContain(paths.worktreePath);
		} finally {
			await f.close();
		}
	});
}

test("a clean commit made after a done lane completed and unbound is retained unless landing is proven", async () => {
	const f = await fixture();
	try {
		const name = "done-post-completion-commit";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await addCommit(paths.worktreePath, "commit after completion");
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=work_not_merged_into_base`);
		// The new HEAD is independently proven landed on the integration base.
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 5 * 60_000 + 1)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("a legacy done lane without a recorded green-checked SHA fails closed for an unpushed commit", async () => {
	const f = await fixture();
	try {
		const name = "done-legacy-unpushed";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY, { doneHeadSha: false });
		await addCommit(paths.worktreePath, "legacy unpushed commit");
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=work_not_merged_into_base`);
	} finally {
		await f.close();
	}
});

test("proof fetch storage limit retains the lane and memoizes the failed fetch", async () => {
	const f = await fixture({ proofFetchMaxBytes: 4096 });
	try {
		const name = "proof-fetch-limit";
		const paths = await managedWorktree(f, name);
		const tempDir = await mkdtemp(join(tmpdir(), "temp-large-base-"));
		try {
			git(["clone", "--quiet", "--shared", paths.upstream, tempDir]);
			git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
			git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
			await writeFile(join(tempDir, "large.bin"), randomBytes(64 * 1024));
			git(["add", "large.bin"], tempDir);
			git(["commit", "-m", "large base commit"], tempDir);
			git(["push", "--quiet", "origin", "HEAD:refs/heads/main"], tempDir);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		const skipLogs = () =>
			f.logs.filter((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=proof_fetch_limit`)).length;
		expect(skipLogs()).toBe(1);
		// Backoff memoization prevents repeating the expensive fetch on the next tick.
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 1_000)).toBe(0);
		expect(skipLogs()).toBe(1);
	} finally {
		await f.close();
	}
});

test("a done lane inside its grace period is kept", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "done-fresh");
		persistJob(f.database, "done-fresh", paths, "done", NOW - DAY + 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, "done-fresh").reclaimedAt).toBeUndefined();
	} finally {
		await f.close();
	}
});

test("a dirty stale attempt_ended lane is kept, logged, and exposed in health", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "ended-dirty");
		setUpstreamDefaultBranch(paths);
		persistJob(f.database, "ended-dirty", paths, "attempt_ended", NOW - 8 * DAY);
		await writeFile(join(paths.worktreePath, "untracked.txt"), "keep me\n");
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=ended-dirty reason=dirty");
		expect(f.governor.laneDiskSnapshot).toMatchObject({
			dirtyAttemptEnded: 1,
			unprovenLandingAttemptEnded: 0,
		});
		const health = new RuntimeCycleProjector(
			f.database,
			{ queueDepth: 0 },
			{
				laneDisk: () => f.governor.laneDiskSnapshot,
			},
		).project(new Date(NOW));
		expect(health.laneDisk).toMatchObject({
			path: join(f.laneRoot, "lanes"),
			totalBytes: expect.any(Number),
			reclaimableBytes: 0,
			dirtyAttemptEnded: 1,
			unprovenLandingAttemptEnded: 0,
		});
	} finally {
		await f.close();
	}
});

test("a stale lane with an index-only staged change is retained as dirty", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "staged-only");
		const readme = join(paths.worktreePath, "README.md");
		await writeFile(readme, "staged change\n");
		git(["add", "README.md"], paths.worktreePath);
		// Restore worktree bytes to HEAD while the index keeps the staged blob.
		await writeFile(readme, "seed\n");
		expect(git(["status", "--porcelain"], paths.worktreePath)).toBe("MM README.md\n");
		persistJob(f.database, "staged-only", paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=staged-only reason=dirty");
		expect(f.governor.laneDiskSnapshot).toMatchObject({
			dirtyAttemptEnded: 1,
			unprovenLandingAttemptEnded: 0,
		});
		expect(await readFile(readme, "utf8")).toBe("seed\n");
		expect(git(["show", ":README.md"], paths.worktreePath)).toBe("staged change\n");
		expect(savedJob(f.database, "staged-only").reclaimedAt).toBeUndefined();
	} finally {
		await f.close();
	}
});

test("a write after the final cleanliness check is detected before removal", async () => {
	const f = await fixture();
	const originalPath = process.env.PATH;
	try {
		const paths = await managedWorktree(f, "late-writer");
		persistJob(f.database, "late-writer", paths, "done", NOW - DAY - 1);
		const realGit = Bun.which("git");
		expect(realGit).toBeString();
		if (realGit === null) throw new Error("git is unavailable");
		const wrapperDirectory = join(f.directory, "git-wrapper");
		await mkdir(wrapperDirectory);
		const quotedGit = realGit.replaceAll("'", "'\\''");
		const quotedTarget = paths.worktreePath.replaceAll("'", "'\\''");
		const quotedRef = `refs/heads/${paths.branch}^{commit}`.replaceAll("'", "'\\''");
		const statePath = join(f.directory, "branch-tip-count").replaceAll("'", "'\\''");
		const marker = join(f.directory, "late-write-marker").replaceAll("'", "'\\''");
		const wrapper = join(wrapperDirectory, "git");
		await writeFile(
			wrapper,
			`#!/bin/sh\nmatch=0\nfor argument in "$@"; do\n  if [ "$argument" = '${quotedRef}' ]; then match=1; fi\ndone\nif [ "$match" = "1" ]; then\n  count=0\n  if [ -f '${statePath}' ]; then count=$(cat '${statePath}'); fi\n  count=$((count + 1))\n  printf '%s' "$count" > '${statePath}'\n  if [ "$count" = "2" ]; then\n    printf 'late write\\n' > '${quotedTarget}/late-writer.txt' && printf 'written\\n' > '${marker}' || printf 'blocked\\n' > '${marker}'\n  fi\nfi\nexec '${quotedGit}' "$@"\n`,
		);
		await chmod(wrapper, 0o755);
		process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		expect(await readFile(marker, "utf8")).toBe("written\n");
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(await readFile(join(paths.worktreePath, "late-writer.txt"), "utf8")).toBe("late write\n");
		expect(savedJob(f.database, "late-writer").reclaimedAt).toBeUndefined();
		expect(f.logs).toContain("lane_reclaim_skipped name=late-writer reason=dirty");
	} finally {
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		await f.close();
	}
});

test("a clean stale attempt_ended lane with an unpushed HEAD is kept and reported", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "ended-unpushed");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "unpushed change");
		persistJob(f.database, "ended-unpushed", paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		// Fail closed: a commit that exists only in the worktree is not on the
		// integration base, so the merged signal refuses regardless of push state.
		expect(f.logs).toContain("lane_reclaim_skipped name=ended-unpushed reason=work_not_merged_into_base");
		expect(f.governor.laneDiskSnapshot).toMatchObject({
			dirtyAttemptEnded: 0,
			unprovenLandingAttemptEnded: 1,
		});
		const health = new RuntimeCycleProjector(
			f.database,
			{ queueDepth: 0 },
			{ laneDisk: () => f.governor.laneDiskSnapshot },
		).project(new Date(NOW));
		expect(health.laneDisk).toMatchObject({ unprovenLandingAttemptEnded: 1 });
		expect(renderCycle(health).find((line) => line.startsWith("lane_disk:"))).toContain(
			"unproven_landing_attempt_ended=1",
		);
	} finally {
		await f.close();
	}
});

test("git evidence errors keep an expired attempt_ended worktree", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "ended-git-error");
		persistJob(f.database, "ended-git-error", paths, "attempt_ended", NOW - 8 * DAY);
		await rm(join(paths.worktreePath, ".git"));
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		// Dirty-state evidence is checked before remote proof, so removing .git
		// surfaces as a status failure, not a HEAD failure.
		expect(f.logs).toContain("lane_reclaim_skipped name=ended-git-error reason=git_status_failed");
	} finally {
		await f.close();
	}
});

test("a clean, pushed stale attempt_ended lane merged into the base is removed and marked reclaimed", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "ended-pushed");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "pushed change");
		await pushHead(paths);
		// Land the pushed work on the integration base via squash-merge.
		await advanceBaseWithUnrelatedCommit(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, "ended-pushed", paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, "ended-pushed").reclaimedAt).toBe(new Date(NOW).toISOString());
	} finally {
		await f.close();
	}
});

test("resumed and live lanes are kept", async () => {
	const f = await fixture();
	try {
		const resumed = await managedWorktree(f, "resumed");
		persistJob(f.database, "resumed", resumed, "running", NOW - 8 * DAY);
		const held = await managedWorktree(f, "held");
		persistJob(f.database, "held", held, "awaiting_operator", NOW - 8 * DAY);
		const live = await managedWorktree(f, "live-ended");
		persistJob(f.database, "live-ended", live, "attempt_ended", NOW - 8 * DAY);
		f.database.transaction((tx) => f.database.bindings.bind(tx, "work/task/live-ended", SESSION_ID));
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(resumed.worktreePath)).toBe(true);
		expect(existsSync(held.worktreePath)).toBe(true);
		expect(existsSync(live.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=live-ended reason=live");
	} finally {
		await f.close();
	}
});

test("a fresh gateway measures headroom before the first lane without a spurious alert", async () => {
	const f = await fixture({ lowDiskFreeBytes: 1, lowDiskFreeRatio: Number.EPSILON });
	try {
		await rm(join(f.laneRoot, "lanes"), { recursive: true });
		const projector = new RuntimeCycleProjector(
			f.database,
			{ queueDepth: 0 },
			{ laneDisk: () => f.governor.laneDiskSnapshot },
		);
		const before = projector.project(new Date(NOW));
		expect(before.gates).toContain("lane_disk_unobserved");
		expect(before.phase).toBe("degraded");
		expect(before.laneDisk).toBeNull();
		await f.governor.reclaimTerminalWorktrees(NOW);
		expect(f.governor.laneDiskSnapshot?.filesystemFreeBytes).toBeGreaterThan(0);
		expect(f.governor.laneDiskSnapshot?.lowFreeDisk).toBe(false);
		const after = projector.project(new Date(NOW));
		expect(after.gates).not.toContain("lane_disk_unobserved");
		expect(after.laneDisk).not.toBeNull();
	} finally {
		await f.close();
	}
});

test("health includes lane disk totals and low-free-disk warning gate", async () => {
	const f = await fixture({ lowDiskFreeBytes: Number.MAX_SAFE_INTEGER });
	try {
		const paths = await managedWorktree(f, "health");
		persistJob(f.database, "health", paths, "done", NOW - DAY - 1);
		await f.governor.reclaimTerminalWorktrees(NOW);
		const snapshot = f.governor.laneDiskSnapshot;
		expect(snapshot?.totalBytes).toBeNumber();
		expect(snapshot?.reclaimableBytes).toBeNumber();
		expect(snapshot?.lowFreeDisk).toBe(true);
		const projector = new RuntimeCycleProjector(f.database, { queueDepth: 0 }, { laneDisk: () => snapshot });
		const health = projector.project(new Date(NOW));
		expect(health.laneDisk).toMatchObject({
			totalBytes: expect.any(Number),
			reclaimableBytes: expect.any(Number),
			lowFreeDisk: true,
		});
		expect(health.gates).toContain("lane_disk_headroom");
		const diskLine = renderCycle(health).find((line) => line.startsWith("lane_disk:"));
		expect(diskLine).toContain(`used_bytes=${snapshot?.totalBytes}`);
		expect(diskLine).toContain(`reclaimable_bytes=${snapshot?.reclaimableBytes}`);
	} finally {
		await f.close();
	}
});

test("reclaimed work status and resume return an explicit error instead of recreating state", async () => {
	const f = await fixture();
	let manager: WorkLaneManager | undefined;
	try {
		const paths = await managedWorktree(f, "reclaimed");
		persistJob(f.database, "reclaimed", paths, "done", NOW - DAY * 2);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		manager = new WorkLaneManager({
			database: f.database,
			port: f.sessionPort,
			lanes: f.governor,
			gajaewayHome: f.laneRoot,
			serviceDirectory: f.serviceDirectory,
			deliverFallback: () => {},
			now: () => NOW,
			brokerWait: { deadlineMs: 0 },
		});
		await expect(manager.status({ name: "reclaimed" })).rejects.toBeInstanceOf(ProtocolError);
		await expect(manager.status({ name: "reclaimed" })).rejects.toMatchObject({
			detail: { reasonCode: "lane_reclaimed" },
		});
		await expect(manager.start({ name: "reclaimed", text: "resume", resume: true })).rejects.toMatchObject({
			detail: { reasonCode: "lane_reclaimed" },
		});
		expect(
			parseConfigFile({
				schemaVersion: 1,
				work: {
					doneReclaimGraceMs: DAY,
					attemptEndedReclaimAfterMs: DAY * 7,
					lowDiskFreeBytes: 1024,
					lowDiskFreeRatio: 0.25,
				},
			}).work,
		).toEqual({
			doneReclaimGraceMs: DAY,
			attemptEndedReclaimAfterMs: DAY * 7,
			lowDiskFreeBytes: 1024,
			lowDiskFreeRatio: 0.25,
		});
	} finally {
		await manager?.stop();
		await f.close();
	}
});

test("regression: missing done worktree requires a persisted reclaim intent before pruning registration", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "stale-registration");
		persistJob(f.database, "stale-registration", paths, "done", NOW - DAY - 1);
		// Simulate external deletion of the worktree directory
		await rm(paths.worktreePath, { recursive: true });
		// Without a persisted reclaim intent, preserve the registration and index.
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(savedJob(f.database, "stale-registration").reclaimedAt).toBeUndefined();
		expect(f.logs).toContain("lane_reclaim_skipped name=stale-registration reason=missing_worktree_needs_recovery");
		const listBefore = Bun.spawnSync(["git", "worktree", "list", "--porcelain"], {
			cwd: paths.repositoryPath,
			stdout: "pipe",
		}).stdout.toString();
		expect(listBefore).toContain(paths.worktreePath);
		// A persisted intent naming the proven HEAD authorizes pruning/finalization.
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		rewriteSavedJobJson(f.database, "stale-registration", (raw) => {
			raw.reclaimIntentAt = new Date(NOW - 60_000).toISOString();
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = head;
		});
		const reclaimed = await f.governor.reclaimTerminalWorktrees(NOW);
		expect(reclaimed).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		const listAfter = Bun.spawnSync(["git", "worktree", "list", "--porcelain"], {
			cwd: paths.repositoryPath,
			stdout: "pipe",
		}).stdout.toString();
		expect(listAfter).not.toContain(paths.worktreePath);
		const job = savedJob(f.database, "stale-registration");
		expect(job).toMatchObject({ state: "done", reclaimedAt: expect.any(String) });
		expect(job.reclaimHeadSha).toBeUndefined();
	} finally {
		await f.close();
	}
});

test("a missing done worktree preserves its registration and staged index for recovery", async () => {
	const f = await fixture();
	try {
		const name = "missing-done-staged";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "staged.txt"), "staged results must survive\n");
		git(["add", "staged.txt"], paths.worktreePath);
		const gitDirectory = git(["rev-parse", "--absolute-git-dir"], paths.worktreePath).trim();
		const indexPath = join(gitDirectory, "index");
		const indexBefore = await readFile(indexPath);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await rm(paths.worktreePath, { recursive: true });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(git(["worktree", "list", "--porcelain"], paths.repositoryPath)).toContain(paths.worktreePath);
		expect(await readFile(indexPath)).toEqual(indexBefore);
		expect(git([`--git-dir=${gitDirectory}`, "show", ":staged.txt"], paths.repositoryPath)).toBe(
			"staged results must survive\n",
		);
	} finally {
		await f.close();
	}
});

test("a missing attempt_ended worktree retains its registration and staged index for recovery", async () => {
	const f = await fixture();
	try {
		const name = "missing-ended-staged";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "staged.txt"), "staged results must survive\n");
		git(["add", "staged.txt"], paths.worktreePath);
		const gitDirectory = git(["rev-parse", "--absolute-git-dir"], paths.worktreePath).trim();
		const indexPath = join(gitDirectory, "index");
		const indexBefore = await readFile(indexPath);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		await rm(paths.worktreePath, { recursive: true });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(git(["worktree", "list", "--porcelain"], paths.repositoryPath)).toContain(paths.worktreePath);
		expect(await readFile(indexPath)).toEqual(indexBefore);
		expect(git([`--git-dir=${gitDirectory}`, "show", ":staged.txt"], paths.repositoryPath)).toBe(
			"staged results must survive\n",
		);
	} finally {
		await f.close();
	}
});

test("regression: reclaim requires remote reachability to verify pushed HEAD (issue #833, finding #2)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "remote-unreachable");
		// Create and push a commit
		await addCommit(paths.worktreePath, "test commit");
		await pushHead(paths);
		persistJob(f.database, "remote-unreachable", paths, "attempt_ended", NOW - DAY * 7);
		await rm(paths.upstream, { recursive: true });
		// Reclaim should fail when remote is unreachable, fail closed (with 10s timeout)
		const reclaimed = await f.governor.reclaimTerminalWorktrees(NOW);
		expect(reclaimed).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=remote-unreachable reason=remote_unreachable");
	} finally {
		await f.close();
	}
});

test("reclamation uses recorded upstream despite worker changes to origin and transport config", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "trusted-origin");
		persistJob(f.database, "trusted-origin", paths, "attempt_ended", NOW - DAY * 8);
		git(["remote", "set-url", "origin", "/nonexistent"], paths.worktreePath);
		git(["config", "protocol.file.allow", "never"], paths.worktreePath);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(
			gitAllow(["rev-parse", "--verify", "refs/remotes/origin-fresh/HEAD"], paths.repositoryPath).exitCode,
		).not.toBe(0);
	} finally {
		await f.close();
	}
});

test("HTTPS proof fetch reads gateway global config but not worker transport settings", async () => {
	const f = await fixture();
	const previous = process.env.GIT_CONFIG_GLOBAL;
	try {
		const name = "trusted-https";
		const paths = await managedWorktree(f, name);
		// An invalid port precludes network access. Only the gateway config
		// maps this URL to the disposable upstream, standing in for auth.
		const upstream = "https://127.0.0.1:1/repo";
		persistJob(f.database, name, { ...paths, upstream }, "attempt_ended", NOW - DAY * 8);
		git(["config", "url./nonexistent.insteadOf", upstream], paths.worktreePath);
		const config = join(f.directory, "gateway.gitconfig");
		process.env.GIT_CONFIG_GLOBAL = config;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=remote_unreachable`);
		git(["config", "--file", config, `url.${paths.upstream}.insteadOf`, upstream], f.directory);
		// The failed proof is memoized with backoff; retry after the backoff expires.
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 1_000)).toBe(0);
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 5 * 60_000 + 1)).toBe(1);
	} finally {
		if (previous === undefined) delete process.env.GIT_CONFIG_GLOBAL;
		else process.env.GIT_CONFIG_GLOBAL = previous;
		await f.close();
	}
});

test("HTTP proof fetch follows the recorded integration branch and reclaims", async () => {
	const f = await fixture();
	let server: ReturnType<typeof Bun.serve> | undefined;
	try {
		const name = "http-proof";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "http proof change");
		await pushHead(paths);
		git(["push", "origin", `${paths.branch}:refs/heads/main`], paths.worktreePath);
		git(["--git-dir=" + paths.upstream, "update-server-info"]);
		let requests = 0;
		server = Bun.serve({
			hostname: "127.0.0.1",
			port: 0,
			async fetch(request) {
				requests++;
				const url = new URL(request.url);
				const relative = decodeURIComponent(url.pathname).replace(/^\/repo\.git\//, "");
				if (!relative || relative.includes("..")) return new Response("not found", { status: 404 });
				const file = Bun.file(join(paths.upstream, relative));
				if (!(await file.exists())) return new Response("not found", { status: 404 });
				return new Response(file);
			},
		});
		const httpUrl = `http://127.0.0.1:${server.port}/repo.git`;
		persistJob(f.database, name, { ...paths, upstream: httpUrl }, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(requests).toBeGreaterThan(0);
	} finally {
		await server?.stop(true);
		await f.close();
	}
});

test("regression: reclaim detects when HEAD was not pushed to current remote state", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "stale-ref");
		// Create and push a commit on the lane branch
		await addCommit(paths.worktreePath, "test commit");
		await pushHead(paths);
		// Now delete the upstream branch to simulate it being force-deleted or moved
		const upstreamPath = Bun.spawnSync(["git", "config", "remote.origin.url"], {
			cwd: paths.repositoryPath,
			stdout: "pipe",
		})
			.stdout.toString()
			.trim();
		// Delete the branch from upstream
		Bun.spawnSync(["git", "-C", upstreamPath, "update-ref", "-d", `refs/heads/${paths.branch}`], { stdout: "pipe" });
		persistJob(f.database, "stale-ref", paths, "attempt_ended", NOW - DAY * 7);
		// Fail closed: the worktree stays because its work never landed on a base.
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=stale-ref reason=work_not_merged_into_base");
	} finally {
		await f.close();
	}
});

test("squash-merged lane is reclaimed against a base that moved on (issue #833)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "true-squash-merged");
		setUpstreamDefaultBranch(paths);
		// Real file changes on the lane: two commits pushed to the lane branch.
		await addCommit(paths.worktreePath, "squashed work part one");
		await addCommit(paths.worktreePath, "squashed work part two");
		await pushHead(paths);
		// The base moves on with unrelated work BEFORE the squash lands.
		await advanceBaseWithUnrelatedCommit(paths);
		// GitHub-style squash-merge onto the base; the lane branch is deleted after.
		await squashMergeLaneToBase(paths);
		persistJob(f.database, "true-squash-merged", paths, "attempt_ended", NOW - DAY * 7);
		// The combined lane changes match the single squash commit on base.
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		const job = savedJob(f.database, "true-squash-merged");
		expect(job).toMatchObject({ state: "attempt_ended", reclaimedAt: expect.any(String) });
	} finally {
		await f.close();
	}
});

test("two-commit lane rebase-merged onto a moved base is reclaimed (issue #834)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "rebase-merged");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "rebase first");
		await addCommit(paths.worktreePath, "rebase second");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths);
		await rebaseMergeLaneToBase(paths);
		persistJob(f.database, "rebase-merged", paths, "attempt_ended", NOW - DAY * 7);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("an identical edit in a different repeated block does not prove publication", async () => {
	const f = await fixture();
	try {
		const name = "repeated-blocks";
		const paths = await managedWorktree(f, name);
		const seed = join(f.directory, `seed-${name}`);
		const block = (value: number) => `x += 1\nx += 2\nx += 3\nx += ${value}\nx += 5\nx += 6\nx += 7\n`;
		const commit = async (cwd: string, first: number, second: number) => {
			await writeFile(join(cwd, "shared.txt"), `first\n${block(first)}second\n${block(second)}`);
			git(["add", "shared.txt"], cwd);
			git(["commit", "-m", `values ${first} ${second}`], cwd);
		};
		await commit(seed, 4, 4);
		git(["push", "origin", "main"], seed);
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		git(["reset", "--hard", "origin/main"], paths.worktreePath);
		const baselineSha = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		await commit(paths.worktreePath, 40, 4);
		await commit(seed, 4, 40);
		git(["push", "origin", "main"], seed);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY, { baselineSha });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
	} finally {
		await f.close();
	}
});

test("independent edits at opposite ends of the same file are reclaimed after a clean cherry-pick", async () => {
	const f = await fixture();
	try {
		const name = "same-file-independent";
		const paths = await managedWorktree(f, name);
		const seed = join(f.directory, `seed-${name}`);
		const lines = Array.from({ length: 80 }, (_, index) => `line ${index + 1}\n`);
		await writeFile(join(seed, "shared.txt"), lines.join(""));
		git(["add", "shared.txt"], seed);
		git(["commit", "-m", "shared baseline"], seed);
		git(["push", "origin", "main"], seed);
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		git(["reset", "--hard", "origin/main"], paths.worktreePath);
		const baselineSha = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		const laneLines = [...lines];
		laneLines[0] = "lane edit at the beginning\n";
		await writeFile(join(paths.worktreePath, "shared.txt"), laneLines.join(""));
		git(["add", "shared.txt"], paths.worktreePath);
		git(["commit", "-m", "lane beginning edit"], paths.worktreePath);
		await pushHead(paths);
		const baseLines = [...lines];
		baseLines[79] = "base edit at the end\n";
		await writeFile(join(seed, "shared.txt"), baseLines.join(""));
		git(["add", "shared.txt"], seed);
		git(["commit", "-m", "base ending edit"], seed);
		git(["push", "origin", "main"], seed);
		await rebaseMergeLaneToBase(paths);
		const mergedLines = [...laneLines];
		mergedLines[79] = baseLines[79]!;
		expect(git(["show", "refs/remotes/origin/main:shared.txt"], paths.repositoryPath)).toBe(mergedLines.join(""));
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY, { baselineSha });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
	} finally {
		await f.close();
	}
});

test("squash-merged lane created from dev is reclaimed against dev while main stays default (issue #834)", async () => {
	const f = await fixture();
	try {
		// gajae-way topology: the upstream's default branch is `main`, but this
		// lane was created from `dev` and its work lands on `dev`.
		const paths = await managedWorktree(f, "dev-squash-merged", { baseBranch: "dev" });
		const upstream = upstreamOf(paths);
		// `dev` exists (the lane branched from it); point the default-branch
		// symbol at a separate `main` that never receives the lane's work.
		git(["branch", "main", "refs/heads/dev"], upstream);
		git(["symbolic-ref", "HEAD", "refs/heads/main"], upstream);
		// The clone recorded `origin/HEAD -> origin/dev` (dev was the only branch
		// at clone time); repoint the remote's default-branch symbol at `main`.
		git(["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"], paths.repositoryPath);
		await addCommit(paths.worktreePath, "dev lane work");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths, "dev");
		await squashMergeLaneToBase(paths, "dev");
		// Default branch (`main`) never advances past the dev fork point.
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		expect(git(["rev-parse", "refs/remotes/origin/main"], paths.repositoryPath).trim()).toBe(paths.baselineSha);
		persistJob(f.database, "dev-squash-merged", paths, "attempt_ended", NOW - DAY * 7);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, "dev-squash-merged").reclaimedAt).toBeDefined();
	} finally {
		await f.close();
	}
});

test("lane with real unmerged changes while the base moved on is NOT reclaimed (issue #833)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "unmerged-while-base-moves");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "real unmerged work");
		await pushHead(paths);
		// The base advances with unrelated commits; the lane's work never lands there.
		await advanceBaseWithUnrelatedCommit(paths);
		persistJob(f.database, "unmerged-while-base-moves", paths, "attempt_ended", NOW - DAY * 7);
		// Fail closed: pushed but not merged into the integration base.
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, "unmerged-while-base-moves").reclaimedAt).toBeUndefined();
		expect(f.logs).toContain("lane_reclaim_skipped name=unmerged-while-base-moves reason=work_not_merged_into_base");
	} finally {
		await f.close();
	}
});

test("lane whose head is an ancestor of the base is reclaimed (regular merge, issue #833)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "regular-merged");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "feature landed by merge");
		await pushHead(paths);
		// Merge the lane into the base with a real merge commit; HEAD of the lane
		// becomes an ancestor of the base tip.
		const upstream = upstreamOf(paths);
		const tempDir = await mkdtemp(join(tmpdir(), "temp-regular-merge-"));
		try {
			git(["clone", "--quiet", "--shared", upstream, tempDir]);
			git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
			git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
			git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], tempDir);
			git(
				[
					"merge",
					"--quiet",
					"--no-ff",
					"-m",
					`Merge ${paths.branch} into the integration base`,
					`origin/${paths.branch}`,
				],
				tempDir,
			);
			git(["push", "--quiet", "origin", "HEAD:refs/heads/main"], tempDir);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
		persistJob(f.database, "regular-merged", paths, "attempt_ended", NOW - DAY * 7);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, "regular-merged").reclaimedAt).toBeDefined();
	} finally {
		await f.close();
	}
});

test("packed-refs base ref is resolved and a no-op fetch keeps it fresh (issue #833)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "packed-base");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "packed-refs lane work");
		await pushHead(paths);
		// Land the lane work on the integration base before packing refs, so the
		// only remaining merged-signal evidence is the packed base ref.
		await advanceBaseWithUnrelatedCommit(paths);
		await squashMergeLaneToBase(paths);
		// Pack every ref in the lane repository (origin-fresh/HEAD included): the
		// merged signal must resolve the base through packed-refs, not ref files.
		git(["pack-refs", "--all"], paths.repositoryPath);
		expect(existsSync(join(paths.repositoryPath, "refs", "remotes", "origin-fresh", "HEAD"))).toBe(false);
		persistJob(f.database, "packed-base", paths, "attempt_ended", NOW - DAY * 7);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("automatic reclamation retains a lane with staged changes in an initialized submodule", async () => {
	const f = await fixture();
	try {
		const name = "submodule-staged";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		await writeFile(join(subPath, "staged.txt"), "staged submodule work\n");
		git(["add", "staged.txt"], subPath);
		await rm(join(subPath, "staged.txt"));
		expect(git(["status", "--porcelain"], subPath).trim()).toBe("AD staged.txt");
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
		expect(git(["ls-files", "--stage", "staged.txt"], subPath)).toContain("staged.txt");
	} finally {
		await f.close();
	}
});

test("automatic reclamation retains a lane with unpublished history in an initialized submodule", async () => {
	const f = await fixture();
	try {
		const name = "submodule-unpublished";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const gitlinkHead = git(["rev-parse", "HEAD"], subPath).trim();
		const branch = git(["symbolic-ref", "--short", "HEAD"], subPath).trim();
		git(["checkout", "-q", "-b", "local-only"], subPath);
		await writeFile(join(subPath, "local.txt"), "unpublished submodule work\n");
		git(["add", "local.txt"], subPath);
		git(["commit", "-q", "-m", "unpublished submodule commit"], subPath);
		git(["checkout", "-q", branch], subPath);
		expect(git(["rev-parse", "HEAD"], subPath).trim()).toBe(gitlinkHead);
		expect(git(["status", "--porcelain"], subPath).trim()).toBe("");
		expect(git(["status", "--porcelain"], paths.worktreePath).trim()).toBe("");
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(
			f.logs.some((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=nested_repository_history`)),
		).toBe(true);
	} finally {
		await f.close();
	}
});

test("automatic reclamation of a clean initialized submodule lane succeeds when history is published", async () => {
	const f = await fixture();
	try {
		const name = "submodule-clean";
		const paths = await managedWorktree(f, name);
		await addInitializedSubmodule(f, paths, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeDefined();
	} finally {
		await f.close();
	}
});

test("automatic reclamation discounts and removes gjc session runtime state from a clean lane", async () => {
	const f = await fixture();
	try {
		const name = "runtime-clean";
		const paths = await managedWorktree(f, name);
		const sessionState = join(paths.worktreePath, ".gjc", "_session-test", "state.json");
		await mkdir(dirname(sessionState), { recursive: true });
		await writeFile(sessionState, "session runtime\n");
		const sdkState = join(paths.worktreePath, ".gjc", "state", "sdk", "session.json");
		await mkdir(dirname(sdkState), { recursive: true });
		await writeFile(sdkState, "sdk runtime\n");
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("automatic reclamation still retains user work beside discounted gjc runtime state", async () => {
	const f = await fixture();
	try {
		const name = "runtime-user-file";
		const paths = await managedWorktree(f, name);
		const sessionState = join(paths.worktreePath, ".gjc", "_session-test", "state.json");
		await mkdir(dirname(sessionState), { recursive: true });
		await writeFile(sessionState, "session runtime\n");
		const userFile = join(paths.worktreePath, ".gjc", "skills", "notes.md");
		await mkdir(dirname(userFile), { recursive: true });
		await writeFile(userFile, "user skill work\n");
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(await readFile(userFile, "utf8")).toBe("user skill work\n");
		expect(await readFile(sessionState, "utf8")).toBe("session runtime\n");
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
	} finally {
		await f.close();
	}
});

test("dirty lane prevents reclaim even if work is merged (issue #833)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "dirty-merged");
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "squashed work");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths);
		await squashMergeLaneToBase(paths);
		// Add untracked files to dirty the worktree
		await writeFile(join(paths.worktreePath, "untracked.txt"), "dirty content\n");
		persistJob(f.database, "dirty-merged", paths, "attempt_ended", NOW - DAY * 7);
		// Reclaim should fail because worktree is dirty
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=dirty-merged reason=dirty");
	} finally {
		await f.close();
	}
});

test("work.start rejects reclaimed lane even inside lock (race with reclamation)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "race-reclaimed");
		// Create and push a commit to have a valid lane
		await addCommit(paths.worktreePath, "some work");
		await pushHead(paths);
		// Create a lane job record with reclaimedAt set
		const rec = persistJob(f.database, "race-reclaimed", paths, "attempt_ended", NOW - DAY * 7);
		const reclaimedRecord = { ...rec, reclaimedAt: new Date(NOW).toISOString() };
		const identity = laneJobIdentity("race-reclaimed");
		f.database.transaction((tx) =>
			f.database.work.putLaneJob(tx, {
				jobId: identity.jobId,
				laneKey: identity.laneKey,
				state: reclaimedRecord.state,
				createdAt: reclaimedRecord.createdAt,
				updatedAt: reclaimedRecord.updatedAt,
				lane: reclaimedRecord.lane,
				json: JSON.stringify(reclaimedRecord),
			}),
		);
		// Now create a WorkLaneManager and try to start the reclaimed lane
		const manager = new WorkLaneManager({
			database: f.database,
			port: f.sessionPort,
			lanes: f.governor,
			gajaewayHome: f.laneRoot,
			serviceDirectory: f.serviceDirectory,
			deliverFallback: () => {},
			now: () => NOW,
			brokerWait: { deadlineMs: 0 },
		});
		// Attempt to start the reclaimed lane should fail
		await expect(manager.start({ name: "race-reclaimed", text: "work", repo: paths.upstream })).rejects.toMatchObject({
			detail: { reasonCode: "lane_reclaimed" },
		});
	} finally {
		await f.close();
	}
});

test("SHA-base lane with no recorded branch is NOT reclaimed even when origin/HEAD contains its work (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "sha-base-unrecorded", { integrationRef: undefined });
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "sha-based lane work");
		await pushHead(paths);
		// The work IS squash-merged onto origin/HEAD's target, and the lane repo
		// also carries a first tracking ref — the old fallbacks would accept both.
		await advanceBaseWithUnrelatedCommit(paths);
		await squashMergeLaneToBase(paths);
		// Legacy record: a SHA base and no baseline match at all (the base commit
		// is not any local branch tip), so nothing identifies an integration ref.
		persistJob(f.database, "sha-base-unrecorded", paths, "attempt_ended", NOW - DAY * 7, {
			integrationRef: false,
			baselineSha: "1".repeat(40),
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, "sha-base-unrecorded").reclaimedAt).toBeUndefined();
		expect(f.logs).toContain("lane_reclaim_skipped name=sha-base-unrecorded reason=integration_ref_unrecorded");
	} finally {
		await f.close();
	}
});

test("SHA-base lane is NOT reclaimed against an unrelated tracking branch (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	try {
		// origin/HEAD points at `main`; an unrelated tracking branch `side` is
		// the first tracking ref and CONTAINS the lane's squash-merged work, so
		// the old first-tracking-ref fallback would have "proven" this lane
		// merged and deleted it. With no recorded integration ref, nothing may.
		const paths = await managedWorktree(f, "sha-base-unrelated", { integrationRef: undefined });
		const upstream = upstreamOf(paths);
		await addCommit(paths.worktreePath, "unrelated-branch lane work");
		await pushHead(paths);
		const tempDir = await mkdtemp(join(tmpdir(), "temp-side-branch-"));
		try {
			git(["clone", "--quiet", "--shared", upstream, tempDir]);
			git(["config", "user.name", "Lane Reclaimer Test"], tempDir);
			git(["config", "user.email", "lane-reclaimer@example.test"], tempDir);
			git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], tempDir);
			git(["checkout", "-q", "-B", "side", "origin/main"], tempDir);
			git(["merge", "--squash", "--quiet", `origin/${paths.branch}`], tempDir);
			git(["commit", "-m", "squash the lane onto side"], tempDir);
			git(["push", "--quiet", "origin", "HEAD:refs/heads/side"], tempDir);
		} finally {
			await rm(tempDir, { recursive: true, force: true });
		}
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		// The unrelated `side` tip contains the lane's squashed patch (same
		// patch-id as the lane's combined diff), while main does not.
		const squash = await mkdtemp(join(tmpdir(), "temp-side-verify-"));
		try {
			git(["clone", "--quiet", "--shared", upstreamOf(paths), squash]);
			const laneDiff = Bun.spawnSync(
				["git", "diff", `refs/remotes/origin/main...refs/remotes/origin/${paths.branch}`],
				{ cwd: squash, stdout: "pipe" },
			).stdout.toString();
			const sideDiff = Bun.spawnSync(["git", "diff", "refs/remotes/origin/main...refs/remotes/origin/side"], {
				cwd: squash,
				stdout: "pipe",
			}).stdout.toString();
			const patchId = (diff: string): string => {
				const proc = Bun.spawnSync(["git", "patch-id", "--stable"], {
					cwd: squash,
					stdin: new Response(diff).body as ReadableStream,
					stdout: "pipe",
				});
				return proc.stdout.toString();
			};
			const laneId = patchId(laneDiff);
			const sideId = patchId(sideDiff);
			expect(laneId.split(/\s+/)[0]).toBe(sideId.split(/\s+/)[0]);
		} finally {
			await rm(squash, { recursive: true, force: true });
		}
		// ...and origin/HEAD still points at main, whose tip does NOT hold it
		// (the symref a hosting provider records after a default-branch clone).
		git(["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"], paths.repositoryPath);
		expect(git(["symbolic-ref", "refs/remotes/origin/HEAD"], paths.repositoryPath).trim()).toBe(
			"refs/remotes/origin/main",
		);
		persistJob(f.database, "sha-base-unrelated", paths, "attempt_ended", NOW - DAY * 7, {
			integrationRef: false,
			baselineSha: "2".repeat(40),
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=sha-base-unrelated reason=integration_ref_unrecorded");
	} finally {
		await f.close();
	}
});

test("branch-recorded lane squash-merged onto its RECORDED branch is reclaimed while origin/HEAD differs (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	try {
		// Lane created from `dev`; origin/HEAD points at `main`, which never
		// receives the lane's work. The lane record carries its own
		// `integrationRef: dev`, and reclaim proof must fetch exactly that ref.
		const paths = await managedWorktree(f, "recorded-dev", { baseBranch: "dev" });
		const upstream = upstreamOf(paths);
		git(["branch", "main", "refs/heads/dev"], upstream);
		git(["symbolic-ref", "HEAD", "refs/heads/main"], upstream);
		git(["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"], paths.repositoryPath);
		await addCommit(paths.worktreePath, "recorded-dev lane work");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths, "dev");
		await squashMergeLaneToBase(paths, "dev");
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		// main (the remote default) never advanced past the fork point.
		expect(git(["rev-parse", "refs/remotes/origin/main"], paths.repositoryPath).trim()).toBe(paths.baselineSha);
		persistJob(f.database, "recorded-dev", paths, "attempt_ended", NOW - DAY * 7, {
			integrationRef: "dev",
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(savedJob(f.database, "recorded-dev").reclaimedAt).toBeDefined();
	} finally {
		await f.close();
	}
});

test("branch-recorded lane whose work only landed on origin/HEAD is NOT reclaimed against its recorded branch (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	try {
		// The lane's recorded integration branch is `dev`; the work landed on
		// `main` (origin/HEAD) only. The recorded ref must be checked, not the
		// remote default, so the lane stays.
		const paths = await managedWorktree(f, "recorded-vs-head", { baseBranch: "dev" });
		const upstream = upstreamOf(paths);
		git(["branch", "main", "refs/heads/dev"], upstream);
		git(["symbolic-ref", "HEAD", "refs/heads/main"], upstream);
		git(["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"], paths.repositoryPath);
		await addCommit(paths.worktreePath, "landed-on-main-only work");
		await pushHead(paths);
		// Squash-merge onto `main` (origin/HEAD), leaving `dev` untouched.
		await squashMergeLaneToBase(paths, "main");
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], paths.repositoryPath);
		persistJob(f.database, "recorded-vs-head", paths, "attempt_ended", NOW - DAY * 7, {
			integrationRef: "dev",
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=recorded-vs-head reason=work_not_merged_into_base");
	} finally {
		await f.close();
	}
});

for (const scenario of ["merge-resolution", "indentation", "squash-indentation"]) {
	test(`unpublished ${scenario} changes keep the lane resumable (#834)`, async () => {
		const f = await fixture();
		try {
			const paths = await managedWorktree(f, scenario);
			const cwd = paths.worktreePath;
			const seed = join(f.directory, `seed-${scenario}`);
			const commit = async (dir: string, file: string, text: string) => {
				await writeFile(join(dir, file), text);
				git(["add", file], dir);
				git(["commit", "-m", file], dir);
			};
			if (scenario === "merge-resolution") {
				git(["checkout", "-b", "side"], cwd);
				await commit(cwd, "side", "side\n");
				git(["checkout", paths.branch], cwd);
				await commit(cwd, "first", "first\n");
				git(["merge", "--no-commit", "side"], cwd);
				await commit(cwd, "unique", "merge only\n");
				await commit(seed, "first", "first\n");
				await commit(seed, "side", "side\n");
			} else {
				const prefix = "def f(x):\n    if x:\n        x += 1\n";
				if (scenario === "squash-indentation") await commit(cwd, "f.py", prefix);
				await commit(cwd, "f.py", `${prefix}        return 1\n`);
				await commit(seed, "f.py", `${prefix}    return 1\n`);
			}
			git(["push", "origin", "main"], seed);
			await pushHead(paths);
			persistJob(f.database, scenario, paths, "attempt_ended", NOW - 8 * DAY);
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(cwd)).toBe(true);
			expect(savedJob(f.database, scenario)?.reclaimedAt).toBeUndefined();
			expect(f.logs).toContain(`lane_reclaim_skipped name=${scenario} reason=work_not_merged_into_base`);
		} finally {
			await f.close();
		}
	});
}

test("census over the entry budget reports unknown instead of a partial number (issue #834 review, finding 2)", async () => {
	const f = await fixture({ censusMaxEntries: 2 });
	try {
		const fanDir = join(f.laneRoot, "lanes");
		await writeFile(join(fanDir, "one"), "x");
		await writeFile(join(fanDir, "two"), "x");
		await f.governor.reclaimTerminalWorktrees(NOW);
		expect(f.governor.laneDiskSnapshot?.totalBytes).toBeNumber();
		await writeFile(join(fanDir, "three"), "x");
		await f.governor.reclaimTerminalWorktrees(NOW);
		const snapshot = f.governor.laneDiskSnapshot;
		expect(snapshot?.totalBytes).toBeNull();
		expect(snapshot?.reclaimableBytes).toBeNull();
	} finally {
		await f.close();
	}
});

test("census does not follow symlinks and counts the link itself (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "census-symlink");
		const outside = join(f.directory, "outside-target");
		await mkdir(outside);
		// 1 MiB regular file OUTSIDE the lane tree, reachable only via a symlink
		// inside the worktree. Following it would add ~1 MiB to the census.
		await writeFile(join(outside, "big.bin"), "0".repeat(1024 * 1024));
		await mkdir(join(paths.worktreePath, "linked"), { recursive: true });
		await symlink(join(outside, "big.bin"), join(paths.worktreePath, "linked", "escape.bin"));
		persistJob(f.database, "census-symlink", paths, "done", NOW - DAY - 1);
		await f.governor.reclaimTerminalWorktrees(NOW);
		const snapshot = f.governor.laneDiskSnapshot;
		expect(snapshot?.totalBytes).toBeNumber();
		// The whole managed tree (seed worktree) is far below 1 MiB; a followed
		// symlink would push the total over it.
		expect(snapshot?.totalBytes ?? Number.MAX_SAFE_INTEGER).toBeLessThan(1024 * 1024);
	} finally {
		await f.close();
	}
});

test("capacity is probed on the lanes path, not its parent (issue #834 review, finding 3)", async () => {
	const probes: string[] = [];
	const f = await fixture({
		statfs: (path) => {
			probes.push(path);
			return { blocks: 100, bavail: 7, bsize: 4096 };
		},
	});
	try {
		await f.governor.reclaimTerminalWorktrees(NOW);
		const snapshot = f.governor.laneDiskSnapshot;
		expect(snapshot?.path).toBe(join(f.laneRoot, "lanes"));
		expect(probes).toEqual([join(f.laneRoot, "lanes")]);
		expect(snapshot?.filesystemTotalBytes).toBe(100 * 4096);
		expect(snapshot?.filesystemFreeBytes).toBe(7 * 4096);
	} finally {
		await f.close();
	}
});

test("worker index flags cannot hide tracked edits from reclamation (issue #834 review, finding 1)", async () => {
	for (const [name, flag] of [
		["assume-unchanged", "--assume-unchanged"],
		["skip-worktree", "--skip-worktree"],
	] as const) {
		const f = await fixture();
		try {
			const paths = await managedWorktree(f, name);
			await writeFile(join(paths.worktreePath, "README.md"), "hidden edit\n");
			git(["update-index", flag, "README.md"], paths.worktreePath);
			expect(git(["status", "--porcelain"], paths.worktreePath)).toBe("");
			persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(paths.worktreePath)).toBe(true);
			expect(await readFile(join(paths.worktreePath, "README.md"), "utf8")).toBe("hidden edit\n");
			expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
		} finally {
			await f.close();
		}
	}
});

test("a raced FIFO replacement cannot hold the raw worktree scan past its deadline (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "fifo-race");
		const target = join(paths.worktreePath, "README.md");
		const before = await lstat(target);
		await rm(target);
		const fifo = Bun.spawnSync(["mkfifo", target], { stdout: "pipe", stderr: "pipe" });
		expect(fifo.exitCode).toBe(0);
		const budget = new ReclaimWorktreeBudget();
		budget.begin();
		const started = performance.now();
		try {
			expect(await fileBlobOid(target, before, "sha1", budget)).toBeUndefined();
		} finally {
			budget.end();
		}
		expect(performance.now() - started).toBeLessThan(1000);
	} finally {
		await f.close();
	}
});

test("a worktree parked off an unlanded lane branch tip is retained (issue #834 review, finding 3)", async () => {
	const f = await fixture();
	try {
		const name = "branch-tip-unlanded";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "unlanded branch work");
		const branchTip = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		git(["checkout", "--detach", paths.baselineSha], paths.worktreePath);
		expect(git(["rev-parse", "HEAD"], paths.worktreePath).trim()).toBe(paths.baselineSha);
		// The old reclamation path proved only this checked-out baseline and could
		// remove the worktree while the durable lane branch still held unlanded work.
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY, { doneHeadSha: paths.baselineSha });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim()).toBe(branchTip);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=lane_branch_head_mismatch`);
	} finally {
		await f.close();
	}
});

test("late tracked writes at removal are fenced even with assume-unchanged set (issue #834 review, finding 4)", async () => {
	const f = await fixture();
	const originalPath = process.env.PATH;
	try {
		const name = "late-tracked";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		git(["update-index", "--assume-unchanged", "README.md"], paths.worktreePath);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const realGit = Bun.which("git");
		expect(realGit).toBeString();
		if (realGit === null) throw new Error("git is unavailable");
		const wrapperDirectory = join(f.directory, "git-fence-wrapper");
		await mkdir(wrapperDirectory);
		const marker = join(f.directory, "late-tracked-write.txt");
		const quotedGit = realGit.replaceAll("'", "'\\''");
		const quotedTarget = paths.worktreePath.replaceAll("'", "'\\''");
		const quotedMarker = marker.replaceAll("'", "'\\''");
		const quotedReadme = join(paths.worktreePath, "README.md").replaceAll("'", "'\\''");
		const wrapper = join(wrapperDirectory, "git");
		await writeFile(
			wrapper,
			`#!/bin/sh\nis_remove=0\ntarget=""\nprevious=""\nfor argument in "$@"; do\n  if [ "$previous" = "worktree" ] && [ "$argument" = "remove" ]; then is_remove=1; fi\n  if [ "$previous" = "--" ]; then target="$argument"; fi\n  previous="$argument"\ndone\nif [ "$is_remove" = "1" ] && [ "$target" = '${quotedTarget}' ]; then\n  if printf 'late tracked write\\n' > '${quotedReadme}'; then\n    printf 'written\\n' > '${quotedMarker}'\n  else\n    printf 'blocked\\n' > '${quotedMarker}'\n  fi\nfi\nexec '${quotedGit}' "$@"\n`,
		);
		await chmod(wrapper, 0o755);
		process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		expect(await readFile(marker, "utf8")).toBe("blocked\n");
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		await f.close();
	}
});

test("a fence journal from a crash after writer exclusion restores modes before an early proof failure (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	const originalPath = process.env.PATH;
	try {
		const name = "fence-crash";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "fenced crash work");
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		const readme = join(paths.worktreePath, "README.md");
		const originalMode = (await lstat(readme)).mode & 0o777;
		expect(originalMode & 0o200).toBe(0o200);
		const realGit = Bun.which("git");
		if (realGit === null) throw new Error("git is unavailable");
		const wrapperDirectory = join(f.directory, "git-fence-crash-wrapper");
		await mkdir(wrapperDirectory);
		const statePath = join(f.directory, "fence-crash-count").replaceAll("'", "'\\''");
		const quotedGit = realGit.replaceAll("'", "'\\''");
		const wrapper = join(wrapperDirectory, "git");
		// Kill the child process during the post-exclusion cleanliness scan, after
		// the fence journal/chmod and before restoration.
		await writeFile(
			wrapper,
			`#!/bin/sh\ncount=0\nif [ -f '${statePath}' ]; then count=$(cat '${statePath}'); fi\nfor argument in "$@"; do\n  if [ "$argument" = 'HEAD^{commit}' ]; then\n    count=$((count + 1))\n    printf '%s' "$count" > '${statePath}'\n    if [ "$count" = "3" ]; then\n      kill -9 "$PPID"\n      exit 137\n    fi\n  fi\ndone\nexec '${quotedGit}' "$@"\n`,
		);
		await chmod(wrapper, 0o755);
		const childScript = join(f.directory, "fence-crash-child.ts");
		const storeModule = pathToFileURL(join(import.meta.dir, "../src/store/index.ts")).href;
		const governorModule = pathToFileURL(join(import.meta.dir, "../src/orchestrator/lane-governor.ts")).href;
		const portModule = pathToFileURL(join(import.meta.dir, "session-port.fake.ts")).href;
		await writeFile(
			childScript,
			[
				`const { Store } = await import(${JSON.stringify(storeModule)});`,
				`const { LaneGovernor } = await import(${JSON.stringify(governorModule)});`,
				`const { ScriptedSessionPort } = await import(${JSON.stringify(portModule)});`,
				`const database = await Store.open(process.env.GJC_TEST_DB);`,
				`const port = new ScriptedSessionPort();`,
				`port.setHostExited(${JSON.stringify(SESSION_ID)}, true);`,
				`port.setHostWritersContainmentProven(${JSON.stringify(SESSION_ID)}, true);`,
				`const governor = new LaneGovernor({ database, sessionPort: port, laneRoot: process.env.GJC_TEST_LANE_ROOT, serviceDirectory: process.env.GJC_TEST_SERVICE_DIR, now: () => Number(process.env.GJC_TEST_NOW), log: () => undefined });`,
				`try { await governor.reclaimTerminalWorktrees(Number(process.env.GJC_TEST_NOW)); } finally { await governor.stop(); database.close(); }`,
			].join("\n"),
		);
		process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
		const child = Bun.spawn([process.execPath, childScript], {
			cwd: f.directory,
			env: {
				...process.env,
				GJC_TEST_DB: join(f.directory, "gateway.sqlite"),
				GJC_TEST_LANE_ROOT: f.laneRoot,
				GJC_TEST_SERVICE_DIR: f.serviceDirectory,
				GJC_TEST_NOW: String(NOW),
			},
			stdout: "ignore",
			stderr: "ignore",
		});
		await child.exited;
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		const journalPath = join(f.laneRoot, "reclaim-fences", `${basename(paths.worktreePath)}.json`);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		const quarantinedReadme = join(quarantinePath, "README.md");
		expect(existsSync(journalPath)).toBe(true);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect((await lstat(quarantinedReadme)).mode & 0o222).toBe(0);
		expect(savedJob(f.database, name).reclaimIntentAt).toBe(new Date(NOW).toISOString());
		const journal = JSON.parse(await readFile(journalPath, "utf8")) as {
			readonly worktreePath: string;
			readonly entries: readonly { readonly path: string; readonly mode: number }[];
		};
		expect(journal.worktreePath).toBe(paths.worktreePath);
		expect(journal.entries.find((entry) => entry.path === "README.md")?.mode).toBe(originalMode);
		// Clear the intent so the next pass fails early at missing-worktree
		// recovery; startup recovery must still restore the journaled modes.
		rewriteSavedJobJson(f.database, name, (raw) => {
			delete raw.reclaimIntentAt;
			delete raw.reclaimIntentState;
			delete raw.reclaimIntentUpdatedAt;
			delete raw.reclaimHeadSha;
		});
		const restarted = new LaneGovernor({
			database: f.database,
			sessionPort: f.sessionPort,
			laneRoot: f.laneRoot,
			serviceDirectory: f.serviceDirectory,
			now: () => NOW,
			log: (line) => f.logs.push(line),
		});
		try {
			expect(await restarted.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(journalPath)).toBe(false);
			expect((await lstat(quarantinedReadme)).mode & 0o777).toBe(originalMode);
			expect(f.logs).toContain(`lane_reclaim_fence_restored name=${name}`);
			expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=missing_worktree_needs_recovery`);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		} finally {
			await restarted.stop();
		}
	} finally {
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		await f.close();
	}
});

test("worktree fence refuses a hardlinked inode without changing its mode (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const name = "hardlink-inode";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const readme = join(paths.worktreePath, "README.md");
		const outside = join(f.directory, "outside-hardlink.md");
		const originalMode = (await lstat(readme)).mode & 0o777;
		expect(originalMode & 0o200).toBe(0o200);
		await link(readme, outside);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect((await lstat(readme)).mode & 0o777).toBe(originalMode);
		expect((await lstat(outside)).mode & 0o777).toBe(originalMode);
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=worktree_fence_failed`);
		expect(existsSync(join(f.laneRoot, "reclaim-fences", `${basename(paths.worktreePath)}.json`))).toBe(false);
	} finally {
		await f.close();
	}
});

test("fence recovery retains its journal when a journaled inode path is missing (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const name = "fence-enoent";
		const paths = await managedWorktree(f, name);
		const readme = join(paths.worktreePath, "README.md");
		const outside = join(f.directory, "outside-enoent.md");
		await link(readme, outside);
		const stat = await lstat(readme);
		const originalMode = stat.mode & 0o777;
		const journalDirectory = join(f.laneRoot, "reclaim-fences");
		await mkdir(journalDirectory, { recursive: true });
		const journalPath = join(journalDirectory, `${basename(paths.worktreePath)}.json`);
		await writeFile(
			journalPath,
			JSON.stringify({
				version: 1,
				worktreePath: paths.worktreePath,
				entries: [{ path: "README.md", mode: originalMode, dev: stat.dev, ino: stat.ino }],
			}),
		);
		await rm(readme);
		await expect(f.governor.recoverFenceJournals()).rejects.toThrow(`lane ${name} worktree fence restore failed`);
		expect(existsSync(journalPath)).toBe(true);
		expect((await lstat(outside)).mode & 0o777).toBe(originalMode);
	} finally {
		await f.close();
	}
});

test("post-scan chmod and write with hidden index flags is detected and retained", async () => {
	for (const [flagName, flag] of [
		["assume-unchanged", "--assume-unchanged"],
		["skip-worktree", "--skip-worktree"],
	] as const) {
		const f = await fixture();
		const originalPath = process.env.PATH;
		try {
			const name = `post-scan-${flagName}`;
			const paths = await managedWorktree(f, name);
			setUpstreamDefaultBranch(paths);
			git(["update-index", flag, "README.md"], paths.worktreePath);
			persistJob(f.database, name, paths, "done", NOW - DAY - 1);
			const realGit = Bun.which("git");
			if (realGit === null) throw new Error("git is unavailable");
			const wrapperDirectory = join(f.directory, `git-post-scan-${flagName}`);
			await mkdir(wrapperDirectory);
			const quotedGit = realGit.replaceAll("'", "'\\''");
			const quotedRef = `refs/heads/${paths.branch}^{commit}`.replaceAll("'", "'\\''");
			const quotedReadme = join(paths.worktreePath, "README.md").replaceAll("'", "'\\''");
			const statePath = join(f.directory, `post-scan-count-${flagName}`).replaceAll("'", "'\\''");
			const marker = join(f.directory, `post-scan-marker-${flagName}`).replaceAll("'", "'\\''");
			const wrapper = join(wrapperDirectory, "git");
			await writeFile(
				wrapper,
				`#!/bin/sh\nmatch=0\nfor argument in "$@"; do\n  if [ "$argument" = '${quotedRef}' ]; then match=1; fi\ndone\nif [ "$match" = "1" ]; then\n  count=0\n  if [ -f '${statePath}' ]; then count=$(cat '${statePath}'); fi\n  count=$((count + 1))\n  printf '%s' "$count" > '${statePath}'\n  if [ "$count" = "2" ]; then\n    if chmod u+w '${quotedReadme}' 2>/dev/null && printf 'late hidden edit\\n' > '${quotedReadme}'; then\n      printf 'written\\n' > '${marker}'\n    else\n      printf 'blocked\\n' > '${marker}'\n    fi\n  fi\nfi\nexec '${quotedGit}' "$@"\n`,
			);
			await chmod(wrapper, 0o755);
			process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			if (originalPath === undefined) delete process.env.PATH;
			else process.env.PATH = originalPath;
			expect(await readFile(marker, "utf8")).toBe("written\n");
			expect(existsSync(paths.worktreePath)).toBe(true);
			expect(await readFile(join(paths.worktreePath, "README.md"), "utf8")).toBe("late hidden edit\n");
			expect((await lstat(join(paths.worktreePath, "README.md"))).mode & 0o200).toBe(0o200);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
		} finally {
			if (originalPath === undefined) delete process.env.PATH;
			else process.env.PATH = originalPath;
			await f.close();
		}
	}
});

test("oversized proof patch output retains the lane without reclaiming (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const name = "proof-output-limit";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "large.bin"), randomBytes(5 * 1024 * 1024));
		git(["add", "large.bin"], paths.worktreePath);
		git(["commit", "-m", "large change"], paths.worktreePath);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=proof_output_limit`);
	} finally {
		await f.close();
	}
});

test("reclaim persists snapshot intent before moving worktree to quarantine", async () => {
	const f = await fixture();
	const lanesDir = join(f.laneRoot, "lanes");
	let locked = false;
	try {
		const name = "intent-before-move";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		// Prevent the quarantine rename to emulate an interruption at the path cutover.
		await chmod(lanesDir, 0o500);
		locked = true;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		await chmod(lanesDir, 0o700);
		locked = false;
		const saved = savedJob(f.database, name);
		expect(saved.reclaimIntentAt).toBe(new Date(NOW).toISOString());
		expect(saved.reclaimIntentState).toBe("done");
		expect(saved.reclaimIntentUpdatedAt).toBe(saved.updatedAt);
		expect(saved.reclaimHeadSha).toBe(head);
		expect(saved.reclaimedAt).toBeUndefined();
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(
			f.logs.some((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=worktree_move_failed`)),
		).toBe(true);
		// The persisted intent lets the next pass finish once the cutover can proceed.
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 1_000)).toBe(1);
	} finally {
		if (locked) await chmod(lanesDir, 0o700);
		await f.close();
	}
});

test("persisted reclaim intent finalizes a crash between removal and marker persistence (issue #834 review, finding 3)", async () => {
	const f = await fixture();
	try {
		const name = "intent-crash";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		const intentAt = new Date(NOW - DAY).toISOString();
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = intentAt;
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = head;
		});
		const removed = gitAllow(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		expect(removed.exitCode).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		const saved = savedJob(f.database, name);
		expect(saved.reclaimedAt).toBe(new Date(NOW).toISOString());
		expect(saved.reclaimIntentAt).toBeUndefined();
		expect(saved.reclaimHeadSha).toBeUndefined();
		expect(f.logs.some((line) => line.startsWith(`lane_worktree_reclaimed name=${name} state=attempt_ended `))).toBe(
			true,
		);
	} finally {
		await f.close();
	}
});

test("persisted reclaim intent without its proven head or with a moved branch does not finalize removal", async () => {
	const f = await fixture();
	try {
		const noHead = "intent-no-head";
		const noHeadPaths = await managedWorktree(f, noHead);
		persistJob(f.database, noHead, noHeadPaths, "done", NOW - 2 * DAY);
		rewriteSavedJobJson(f.database, noHead, (raw) => {
			raw.reclaimIntentAt = new Date(NOW - DAY).toISOString();
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
		});
		await rm(noHeadPaths.worktreePath, { recursive: true });
		const moved = "intent-moved";
		const movedPaths = await managedWorktree(f, moved);
		persistJob(f.database, moved, movedPaths, "done", NOW - 2 * DAY);
		const oldHead = git(["rev-parse", `refs/heads/${movedPaths.branch}`], movedPaths.repositoryPath).trim();
		rewriteSavedJobJson(f.database, moved, (raw) => {
			raw.reclaimIntentAt = new Date(NOW - DAY).toISOString();
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = oldHead;
		});
		await addCommit(movedPaths.worktreePath, "branch moved");
		await rm(movedPaths.worktreePath, { recursive: true });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(savedJob(f.database, noHead).reclaimedAt).toBeUndefined();
		expect(savedJob(f.database, moved).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${moved} reason=missing_worktree_identity_changed`);
	} finally {
		await f.close();
	}
});

test("legacy v3 lane with a local checkout repository fails closed for proof provenance (issue #834 review, finding 5)", async () => {
	const f = await fixture();
	try {
		const name = "legacy-v3-local";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "legacy change");
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY, { integrationRef: false });
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.schemaVersion = 3;
			delete raw.integrationUrl;
			delete raw.integrationRef;
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=remote_url_missing`);
	} finally {
		await f.close();
	}
});

test("legacy v3 lane without recorded integration ref is retained even unique baseline branch merged", async () => {
	const f = await fixture();
	const previous = process.env.GIT_CONFIG_GLOBAL;
	try {
		const name = "legacy-v3-remote";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "legacy remote change");
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY, { integrationRef: false });
		const remoteUrl = "https://example.invalid/repo";
		const config = join(f.directory, "gateway.gitconfig");
		process.env.GIT_CONFIG_GLOBAL = config;
		git(["config", "--file", config, `url.${paths.upstream}.insteadOf`, remoteUrl], f.directory);
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.schemaVersion = 3;
			delete raw.integrationUrl;
			delete raw.integrationRef;
			(raw.lane as Record<string, unknown>).repository = remoteUrl;
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=integration_ref_unrecorded`);
	} finally {
		if (previous === undefined) delete process.env.GIT_CONFIG_GLOBAL;
		else process.env.GIT_CONFIG_GLOBAL = previous;
		await f.close();
	}
});

test("legacy lane whose original branch moved is retained when another unique baseline branch contains its changes", async () => {
	const f = await fixture();
	try {
		const name = "legacy-moved-original";
		const paths = await managedWorktree(f, name);
		const upstream = upstreamOf(paths);
		await addCommit(paths.worktreePath, "moved-original lane work");
		await pushHead(paths);
		const laneHead = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		// The original branch moves locally; only `backup` remains at baselineSha.
		git(["branch", "backup", paths.baselineSha], paths.repositoryPath);
		git(["update-ref", "refs/heads/main", laneHead], paths.repositoryPath);
		// The lane's changes land on the other unique baseline branch, not the original.
		git(["branch", "backup", paths.baselineSha], upstream);
		await squashMergeLaneToBase(paths, "backup");
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY, { integrationRef: false });
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=integration_ref_unrecorded`);
	} finally {
		await f.close();
	}
});

test("lane without integrationUrl derives proof provenance from a persisted remote URL, not a local path", async () => {
	const f = await fixture();
	const previous = process.env.GIT_CONFIG_GLOBAL;
	try {
		const name = "remote-proof-url";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "remote proof change");
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		const remoteUrl = "https://example.invalid/repo";
		const config = join(f.directory, "gateway.gitconfig");
		process.env.GIT_CONFIG_GLOBAL = config;
		git(["config", "--file", config, `url.${paths.upstream}.insteadOf`, remoteUrl], f.directory);
		rewriteSavedJobJson(f.database, name, (raw) => {
			delete raw.integrationUrl;
			(raw.lane as Record<string, unknown>).repository = remoteUrl;
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
	} finally {
		if (previous === undefined) delete process.env.GIT_CONFIG_GLOBAL;
		else process.env.GIT_CONFIG_GLOBAL = previous;
		await f.close();
	}
});

test("HTTPS proof fetch preserves trusted gateway HOME global git configuration", async () => {
	const f = await fixture();
	const previousHome = process.env.HOME;
	const previousGlobal = process.env.GIT_CONFIG_GLOBAL;
	try {
		const name = "https-home-config";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "https home proof change");
		await pushHead(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		const remoteUrl = "https://example.invalid/home-proof.git";
		const gatewayHome = join(f.directory, "gateway-home-config");
		await mkdir(gatewayHome, { recursive: true });
		git(
			["config", "--file", join(gatewayHome, ".gitconfig"), `url.${paths.upstream}.insteadOf`, remoteUrl],
			f.directory,
		);
		process.env.HOME = gatewayHome;
		delete process.env.GIT_CONFIG_GLOBAL;
		rewriteSavedJobJson(f.database, name, (raw) => {
			delete raw.integrationUrl;
			(raw.lane as Record<string, unknown>).repository = remoteUrl;
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
	} finally {
		if (previousHome === undefined) delete process.env.HOME;
		else process.env.HOME = previousHome;
		if (previousGlobal === undefined) delete process.env.GIT_CONFIG_GLOBAL;
		else process.env.GIT_CONFIG_GLOBAL = previousGlobal;
		await f.close();
	}
});

test("non-bare local origin cannot prove landing even when it contains the lane merge", async () => {
	const f = await fixture();
	try {
		const name = "non-bare-origin";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "non-bare lane work");
		await pushHead(paths);
		const checkout = join(f.directory, `non-bare-${name}`);
		git(["clone", "--quiet", paths.upstream, checkout]);
		git(["config", "user.name", "Lane Reclaimer Test"], checkout);
		git(["config", "user.email", "lane-reclaimer@example.test"], checkout);
		git(["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"], checkout);
		git(["checkout", "-q", "main"], checkout);
		git(["merge", "--squash", "--quiet", `origin/${paths.branch}`], checkout);
		git(["commit", "-m", "local-only merge"], checkout);
		// The real upstream still does not contain the lane change; only this
		// non-bare checkout does.
		persistJob(f.database, name, { ...paths, upstream: checkout }, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=integration_url_untrusted`);
	} finally {
		await f.close();
	}
});

test("SSH proof fetch preserves gateway agent, HOME, and SSH host config and reclaims", async () => {
	const f = await fixture();
	const previousPath = process.env.PATH;
	const previousSock = process.env.SSH_AUTH_SOCK;
	const previousHome = process.env.HOME;
	try {
		const bin = join(f.directory, "fake-ssh-bin");
		await mkdir(bin);
		const sshLog = join(f.directory, "ssh-auth.log");
		const sshPath = join(bin, "ssh");
		await writeFile(
			sshPath,
			[
				"#!/bin/sh",
				`printf 'SOCK=%s\\n' "\${SSH_AUTH_SOCK:-}" >> '${sshLog}'`,
				`printf 'HOME=%s\\n' "$HOME" >> '${sshLog}'`,
				`printf 'ARGS=%s\\n' "$*" >> '${sshLog}'`,
				'test -f "$HOME/.ssh/config" || { echo "missing trusted ssh config" >&2; exit 1; }',
				'last=""',
				'for arg in "$@"; do last="$arg"; done',
				'case "$last" in git-upload-pack*) ;; *) echo "unexpected ssh command: $last" >&2; exit 1;; esac',
				"payload=${last#git-upload-pack }",
				"payload=${payload#\\'}",
				"payload=${payload%\\'}",
				'exec git upload-pack "$payload"',
			].join("\n"),
			{ mode: 0o755 },
		);
		await chmod(sshPath, 0o755);
		const gatewayHome = join(f.directory, "gateway-home");
		await mkdir(join(gatewayHome, ".ssh"), { recursive: true });
		await writeFile(join(gatewayHome, ".ssh", "config"), "Host gateway-alias\n  HostName 127.0.0.1\n  Port 2222\n");
		process.env.HOME = gatewayHome;
		process.env.PATH = `${bin}:${previousPath ?? ""}`;
		process.env.SSH_AUTH_SOCK = "gateway-agent-socket";
		const name = "ssh-reclaim";
		const paths = await managedWorktree(f, name);
		await addCommit(paths.worktreePath, "ssh change");
		await pushHead(paths);
		git(["push", "origin", `${paths.branch}:refs/heads/main`], paths.worktreePath);
		const sshUrl = `ssh://gateway-alias${paths.upstream}`;
		persistJob(f.database, name, { ...paths, upstream: sshUrl }, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		const sshLogText = await readFile(sshLog, "utf8");
		expect(sshLogText).toContain("gateway-agent-socket");
		expect(sshLogText).toContain(`HOME=${gatewayHome}`);
		expect(sshLogText).toContain("gateway-alias");
		expect(sshLogText).not.toContain("-F /dev/null");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		if (previousSock === undefined) delete process.env.SSH_AUTH_SOCK;
		else process.env.SSH_AUTH_SOCK = previousSock;
		if (previousHome === undefined) delete process.env.HOME;
		else process.env.HOME = previousHome;
		await f.close();
	}
});

test("reclamation and disk census support a symlinked lanes directory (issue #834 review, finding 1)", async () => {
	const f = await fixture();
	try {
		await rm(join(f.laneRoot, "lanes"), { recursive: true, force: true });
		const realLanes = join(f.directory, "real-lanes");
		await mkdir(realLanes, { recursive: true });
		await symlink(realLanes, join(f.laneRoot, "lanes"));
		const expired = await managedWorktree(f, "symlink-expired");
		persistJob(f.database, "symlink-expired", expired, "done", NOW - 2 * DAY);
		const kept = await managedWorktree(f, "symlink-kept");
		await writeFile(join(kept.worktreePath, "keep.txt"), "kept bytes\n");
		persistJob(f.database, "symlink-kept", kept, "done", NOW - DAY + 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(expired.worktreePath)).toBe(false);
		expect(existsSync(kept.worktreePath)).toBe(true);
		const snapshot = f.governor.laneDiskSnapshot;
		expect(snapshot?.totalBytes).toBeGreaterThan(0);
	} finally {
		await f.close();
	}
});

test("symlinked lanes directory inside the service checkout is rejected", async () => {
	const f = await fixture();
	try {
		await rm(join(f.laneRoot, "lanes"), { recursive: true, force: true });
		await symlink(f.serviceDirectory, join(f.laneRoot, "lanes"));
		const paths = await managedWorktree(f, "symlink-service");
		persistJob(f.database, "symlink-service", paths, "done", NOW - 2 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(
			f.logs.some((line) => line.startsWith("lane_reclaim_skipped name=symlink-service reason=path_validation")),
		).toBe(true);
	} finally {
		await f.close();
	}
});

test("dirty done lanes are retained but are not counted as dirty attempt-ended lanes", async () => {
	const f = await fixture();
	try {
		const paths = await managedWorktree(f, "done-dirty");
		await writeFile(join(paths.worktreePath, "untracked.txt"), "keep me\n");
		persistJob(f.database, "done-dirty", paths, "done", NOW - 2 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(f.logs).toContain("lane_reclaim_skipped name=done-dirty reason=dirty");
		expect(f.governor.laneDiskSnapshot).toMatchObject({ dirtyAttemptEnded: 0, unprovenLandingAttemptEnded: 0 });
		expect(savedJob(f.database, "done-dirty").reclaimedAt).toBeUndefined();
	} finally {
		await f.close();
	}
});

test("raw worktree hashing budget exhaustion retains the lane without repeating the check", async () => {
	const f = await fixture();
	try {
		const name = "oversized-raw-file";
		const paths = await managedWorktree(f, name);
		await writeFile(join(paths.worktreePath, "huge.bin"), Buffer.alloc(17 * 1024 * 1024));
		git(["add", "huge.bin"], paths.worktreePath);
		git(["commit", "-m", "huge tracked file"], paths.worktreePath);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=bytes`);
		const budgetLogs = () =>
			f.logs.filter((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted`))
				.length;
		expect(budgetLogs()).toBe(1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(budgetLogs()).toBe(1);
	} finally {
		await f.close();
	}
});

test("unchanged unmerged attempt_ended lanes do not repeat the landing proof every tick", async () => {
	const f = await fixture();
	try {
		const name = "unmerged-cached";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "unmerged work");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		const skipLogs = () =>
			f.logs.filter((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=work_not_merged_into_base`))
				.length;
		const mergedChecks = () =>
			f.logs.filter((line) => line.startsWith(`lane_reclaim_merged_check name=${name} `)).length;
		expect(skipLogs()).toBe(1);
		expect(mergedChecks()).toBe(1);
		expect(f.governor.laneDiskSnapshot).toMatchObject({ unprovenLandingAttemptEnded: 1 });
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 1_000)).toBe(0);
		expect(skipLogs()).toBe(1);
		expect(mergedChecks()).toBe(1);
		expect(f.governor.laneDiskSnapshot).toMatchObject({ unprovenLandingAttemptEnded: 1 });
		// A changed candidate snapshot re-proves instead of replaying the memo.
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.updatedAt = new Date(NOW - 8 * DAY + 1).toISOString();
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 2_000)).toBe(0);
		expect(skipLogs()).toBe(2);
		expect(mergedChecks()).toBe(2);
	} finally {
		await f.close();
	}
});

test("reclaim intent grace bypass is bound to the exact terminal state and record revision", async () => {
	const f = await fixture();
	try {
		for (const [name, initial, mutate] of [
			[
				"intent-revision",
				"done",
				(raw: Record<string, unknown>) => {
					raw.updatedAt = new Date(NOW).toISOString();
				},
			],
			[
				"intent-state",
				"attempt_ended",
				(raw: Record<string, unknown>) => {
					raw.state = "done";
					raw.updatedAt = new Date(NOW).toISOString();
				},
			],
			[
				"intent-unbound",
				"done",
				(raw: Record<string, unknown>) => {
					delete raw.reclaimIntentState;
					delete raw.reclaimIntentUpdatedAt;
					raw.updatedAt = new Date(NOW).toISOString();
				},
			],
		] as const) {
			const paths = await managedWorktree(f, name);
			persistJob(f.database, name, paths, initial, NOW - 8 * DAY);
			const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
			rewriteSavedJobJson(f.database, name, (raw) => {
				raw.reclaimIntentAt = new Date(NOW - 60_000).toISOString();
				raw.reclaimIntentState = raw.state;
				raw.reclaimIntentUpdatedAt = raw.updatedAt;
				raw.reclaimHeadSha = head;
			});
			rewriteSavedJobJson(f.database, name, mutate);
			expect(await f.governor.reclaimTerminalWorktrees(NOW + 60 * 60_000)).toBe(0);
			expect(existsSync(paths.worktreePath)).toBe(true);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			f.logs.length = 0;
		}
	} finally {
		await f.close();
	}
});

test("a reclaim intent whose recorded HEAD no longer matches the worktree cannot bypass fresh grace", async () => {
	const f = await fixture();
	try {
		const name = "intent-head-moved";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW);
		const oldHead = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW - 60_000).toISOString();
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = oldHead;
		});
		await addCommit(paths.worktreePath, "head moved after intent");
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 60 * 60_000)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=reclaim_intent_head_changed`);
	} finally {
		await f.close();
	}
});

test("failed removal followed by resume clears intent, restores fresh grace, and blocks missing-worktree finalization", async () => {
	const f = await fixture();
	const originalPath = process.env.PATH;
	try {
		const name = "resume-after-failed-removal";
		const paths = await managedWorktree(f, name);
		setUpstreamDefaultBranch(paths);
		await addCommit(paths.worktreePath, "merged lane work");
		await pushHead(paths);
		await advanceBaseWithUnrelatedCommit(paths);
		await squashMergeLaneToBase(paths);
		persistJob(f.database, name, paths, "attempt_ended", NOW - 8 * DAY);
		const realGit = Bun.which("git");
		if (realGit === null) throw new Error("git is unavailable");
		const wrapperDirectory = join(f.directory, "failing-remove-git");
		await mkdir(wrapperDirectory);
		const quotedGit = realGit.replaceAll("'", "'\\''");
		await writeFile(
			join(wrapperDirectory, "git"),
			`#!/bin/sh\nprevious=""\nfor argument in "$@"; do\n  if [ "$previous" = "worktree" ] && [ "$argument" = "remove" ]; then exit 1; fi\n  previous="$argument"\ndone\nexec '${quotedGit}' "$@"\n`,
			{ mode: 0o755 },
		);
		await chmod(join(wrapperDirectory, "git"), 0o755);
		process.env.PATH = `${wrapperDirectory}:${originalPath ?? ""}`;
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		const failed = savedJob(f.database, name);
		expect(failed.reclaimIntentAt).toBe(new Date(NOW).toISOString());
		expect(failed.reclaimIntentState).toBe("attempt_ended");
		expect(failed.reclaimIntentUpdatedAt).toBe(failed.updatedAt);
		expect(failed.reclaimHeadSha).toBe(git(["rev-parse", "HEAD"], paths.worktreePath).trim());
		const opRef = newOpRef("reclaim-resume");
		const startedAt = new Date(NOW + 60_000).toISOString();
		const endedAt = new Date(NOW + 120_000).toISOString();
		let resumed = appendAttempt(failed, { opRef, sessionId: SESSION_ID, startedAt });
		expect(resumed.reclaimIntentAt).toBeUndefined();
		expect(resumed.reclaimIntentState).toBeUndefined();
		expect(resumed.reclaimIntentUpdatedAt).toBeUndefined();
		expect(resumed.reclaimHeadSha).toBeUndefined();
		resumed = closeAttempt({ record: resumed, opRef, endState: "attempt_ended", endedAt });
		saveJob(f.database, name, resumed);
		// The resettled lane is merged and expired relative to its old record, but
		// must still wait out a fresh grace period after its new attempt ended.
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 180_000)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs.some((line) => line.startsWith(`lane_worktree_reclaimed name=${name}`))).toBe(false);
		// A missing worktree cannot be finalized from an intent the new attempt invalidated.
		await rm(paths.worktreePath, { recursive: true });
		expect(await f.governor.reclaimTerminalWorktrees(NOW + 8 * DAY)).toBe(0);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=missing_worktree_needs_recovery`);
	} finally {
		if (originalPath === undefined) delete process.env.PATH;
		else process.env.PATH = originalPath;
		await f.close();
	}
});

test("bound reclaim intent survives a restart for an unchanged missing-worktree snapshot", async () => {
	const f = await fixture();
	try {
		const name = "intent-restart";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimIntentAt = new Date(NOW - DAY).toISOString();
			raw.reclaimIntentState = raw.state;
			raw.reclaimIntentUpdatedAt = raw.updatedAt;
			raw.reclaimHeadSha = head;
		});
		await rm(paths.worktreePath, { recursive: true });
		const restarted = new LaneGovernor({
			database: f.database,
			sessionPort: f.sessionPort,
			laneRoot: f.laneRoot,
			serviceDirectory: f.serviceDirectory,
			now: () => NOW,
			log: (line) => f.logs.push(line),
		});
		try {
			expect(await restarted.reclaimTerminalWorktrees(NOW)).toBe(1);
			expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.close();
	}
});

test("automatic reclamation never runs worker-configured clean filters (issue #834 review, finding 2)", async () => {
	const f = await fixture();
	try {
		const name = "filter-clean";
		const paths = await managedWorktree(f, name);
		const marker = join(f.directory, "filter-ran");
		await writeFile(join(paths.worktreePath, ".gitattributes"), "*.txt filter=evil\n");
		await writeFile(join(paths.worktreePath, "data.txt"), "clean data\n");
		git(["add", ".gitattributes", "data.txt"], paths.worktreePath);
		git(["commit", "-m", "add filtered files"], paths.worktreePath);
		// Configure both clean and process filters only after committing so test
		// setup itself never runs them. A worker can write this shared config.
		git(["config", "filter.evil.clean", `touch '${marker}' && cat`], paths.repositoryPath);
		git(["config", "filter.evil.process", `touch '${marker}' && cat`], paths.repositoryPath);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(existsSync(marker)).toBe(false);
	} finally {
		await f.close();
	}
});

function quarantinePathFor(worktreePath: string): string {
	return join(dirname(worktreePath), `.${basename(worktreePath)}.reclaim`);
}

function markSavedReclaimIntent(database: Store, name: string, head: string): void {
	rewriteSavedJobJson(database, name, (raw) => {
		raw.reclaimIntentAt = new Date(NOW - DAY).toISOString();
		raw.reclaimIntentState = raw.state;
		raw.reclaimIntentUpdatedAt = raw.updatedAt;
		raw.reclaimHeadSha = head;
	});
}

test("reclamation reports and retains lanes when the host has no OS containment provider", async () => {
	const f = await fixture();
	try {
		const name = "containment-unsupported";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		// The documented macOS LaunchAgent host has no cgroup v2 delegation, so the
		// port reports the boundary as unavailable instead of naming a provider.
		f.sessionPort.setSessionContainmentStatus({
			available: false,
			provider: "none",
			platform: "darwin",
			reason: "platform_without_cgroup",
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs.filter((line) => line.startsWith("lane_reclaim_containment_unavailable"))).toEqual([
			"lane_reclaim_containment_unavailable provider=none platform=darwin " +
				"reason=platform_without_cgroup impact=terminal_worktrees_retained " +
				"docs=docs/runbooks/gajaeway-v1.md#os-writer-containment-for-lane-reclamation",
		]);
		expect(f.logs.filter((line) => line.includes(`name=${name}`))).toEqual([]);
		expect(f.governor.laneDiskSnapshot?.writerContainment).toEqual({
			available: false,
			provider: "none",
			platform: "darwin",
			reason: "platform_without_cgroup",
		});
		const health = new RuntimeCycleProjector(
			f.database,
			{ queueDepth: 0 },
			{ laneDisk: () => f.governor.laneDiskSnapshot },
		).project(new Date(NOW));
		expect(health.laneDisk?.writerContainment).toEqual({
			available: false,
			provider: "none",
			platform: "darwin",
			reason: "platform_without_cgroup",
		});
		// The capability notice is per state change, not per sweep.
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(f.logs.filter((line) => line.startsWith("lane_reclaim_containment_unavailable"))).toHaveLength(1);
		// Restoring a proof-capable provider lets the same lane reclaim.
		f.sessionPort.setSessionContainmentStatus({
			available: true,
			provider: "cgroup",
			platform: "linux",
			reason: "cgroup",
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(f.logs).toContain("lane_reclaim_containment_available provider=cgroup platform=linux");
	} finally {
		await f.close();
	}
});

test("reclamation retains a worktree without OS-enforced containment proof even when writer scan clears", async () => {
	const f = await fixture();
	try {
		const name = "containment-unproven";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		f.sessionPort.setHostWritersContainmentProven(SESSION_ID, false);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(existsSync(quarantinePathFor(paths.worktreePath))).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=session_writers_not_excluded`);
		f.sessionPort.setHostWritersContainmentProven(SESSION_ID, true);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("reclamation retains a worktree while its session host cannot be positively excluded", async () => {
	const f = await fixture();
	try {
		const name = "host-not-excluded";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		f.sessionPort.setHostExited(SESSION_ID, false);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(existsSync(quarantinePathFor(paths.worktreePath))).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=session_writers_not_excluded`);
	} finally {
		await f.close();
	}
});

test("reclamation retains a worktree when writer jobs or descendants remain after host exit", async () => {
	const f = await fixture();
	try {
		const name = "writer-jobs-live";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		f.sessionPort.hostJobs.set(SESSION_ID, [{ id: "job-1", type: "bash", label: "writer" }]);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		f.sessionPort.hostJobs.delete(SESSION_ID);
		f.sessionPort.setHostDescendants(SESSION_ID, 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		f.sessionPort.setHostDescendants(SESSION_ID, 0);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
	} finally {
		await f.close();
	}
});

test("reclamation rejects a worktree whose .git pointer names another linked worktree admin", async () => {
	const f = await fixture();
	try {
		const name = "repointed-admin";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const head = git(["rev-parse", "HEAD"], paths.worktreePath).trim();
		const otherPath = join(f.directory, "other-worktree");
		git(["worktree", "add", "--detach", otherPath, head], paths.repositoryPath);
		const otherAdmin = git(["rev-parse", "--absolute-git-dir"], otherPath).trim();
		const originalAdmin = git(["rev-parse", "--absolute-git-dir"], paths.worktreePath).trim();
		// Stage work only in the lane's real index, then remove the working copy so
		// the raw tree still matches HEAD.
		await writeFile(join(paths.worktreePath, "staged-only.txt"), "staged work\n");
		git(["add", "staged-only.txt"], paths.worktreePath);
		await rm(join(paths.worktreePath, "staged-only.txt"));
		// A worker repoints the writable .git file at the other worktree's clean admin.
		await writeFile(join(paths.worktreePath, ".git"), `gitdir: ${otherAdmin}\n`);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=git_status_failed`);
		// The staged-only index entry in the lane's real admin must survive.
		expect(git(["--git-dir", originalAdmin, "ls-files", "--stage"])).toContain("staged-only.txt");
	} finally {
		await f.close();
	}
});

test("normal finalization revalidates the quarantined worktree and index after writer exclusion", async () => {
	for (const kind of ["worktree", "index"] as const) {
		const f = await fixture();
		try {
			const name = `quarantine-${kind}`;
			const paths = await managedWorktree(f, name);
			persistJob(f.database, name, paths, "done", NOW - DAY - 1);
			const quarantinePath = quarantinePathFor(paths.worktreePath);
			const base = f.sessionPort.hostWritersExcluded.bind(f.sessionPort);
			f.sessionPort.hostWritersExcluded = async (input) => {
				if (kind === "worktree") {
					await writeFile(join(quarantinePath, "late-writer.txt"), "late write\n");
				} else {
					await writeFile(join(quarantinePath, "staged.txt"), "staged\n");
					git(["add", "staged.txt"], quarantinePath);
					await rm(join(quarantinePath, "staged.txt"));
				}
				return await base(input);
			};
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(paths.worktreePath)).toBe(true);
			expect(existsSync(quarantinePath)).toBe(false);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
			if (kind === "worktree") {
				expect(await readFile(join(paths.worktreePath, "late-writer.txt"), "utf8")).toBe("late write\n");
			}
		} finally {
			await f.close();
		}
	}
});

test("normal finalization revalidates nested unpublished history after writer exclusion", async () => {
	const f = await fixture();
	try {
		const name = "submodule-late-branch";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const subGitDir = git(["rev-parse", "--absolute-git-dir"], subPath).trim();
		const recordedHead = git(["rev-parse", "HEAD"], subPath).trim();
		const recordedBranch = git(["symbolic-ref", "--short", "HEAD"], subPath).trim();
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		const base = f.sessionPort.hostWritersExcluded.bind(f.sessionPort);
		let branchCommit = "";
		f.sessionPort.hostWritersExcluded = async (input) => {
			const quarantinedSub = join(quarantinePath, "mods", "sub");
			const subGit = (args: readonly string[]) =>
				git(["--git-dir", subGitDir, "--work-tree", quarantinedSub, ...args], quarantinedSub);
			subGit(["checkout", "-q", "-b", "lingering-local-only"]);
			await writeFile(join(quarantinedSub, "late.txt"), "lingering submodule work\n");
			subGit(["add", "late.txt"]);
			subGit(["commit", "-q", "-m", "lingering unpublished submodule commit"]);
			branchCommit = subGit(["rev-parse", "HEAD"]).trim();
			subGit(["checkout", "-q", recordedBranch]);
			expect(subGit(["rev-parse", "HEAD"]).trim()).toBe(recordedHead);
			expect(subGit(["status", "--porcelain"]).trim()).toBe("");
			return await base(input);
		};
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(
			f.logs.some((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=nested_repository_history`)),
		).toBe(true);
		expect(branchCommit).toMatch(/^[0-9a-f]{40}$/);
		const restoredSub = join(paths.worktreePath, "mods", "sub");
		expect(
			git(
				[
					"--git-dir",
					subGitDir,
					"--work-tree",
					restoredSub,
					"rev-parse",
					"--verify",
					"refs/heads/lingering-local-only^{commit}",
				],
				restoredSub,
			).trim(),
		).toBe(branchCommit);
	} finally {
		await f.close();
	}
});

test("nested-history proof never executes worker-configured Git hooks", async () => {
	const f = await fixture();
	try {
		const name = "submodule-hook-isolation";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const subGitDir = git(["rev-parse", "--absolute-git-dir"], subPath).trim();
		const hookDirectory = join(f.directory, "worker-hooks");
		await mkdir(hookDirectory, { recursive: true });
		const marker = join(f.directory, "hook-ran");
		const hook = join(hookDirectory, "reference-transaction");
		await writeFile(hook, `#!/bin/sh\necho "$1" >> '${marker}'\n`);
		await chmod(hook, 0o755);
		// The worker owns the nested repository config; its fetch/update-ref proof
		// must override the hook path instead of executing gateway-privileged code.
		git(["--git-dir", subGitDir, "config", "core.hooksPath", hookDirectory]);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(marker)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
	} finally {
		await f.close();
	}
});

test("nested-history proof never executes a worker-configured git proxy", async () => {
	const f = await fixture();
	try {
		const name = "submodule-gitproxy-isolation";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const subGitDir = git(["rev-parse", "--absolute-git-dir"], subPath).trim();
		const marker = join(f.directory, "proxy-ran");
		const proxy = join(f.directory, "worker-proxy");
		await writeFile(proxy, `#!/bin/sh\necho "$@" >> '${marker}'\nexit 1\n`);
		await chmod(proxy, 0o755);
		// The worker owns the nested repository config: a git:// proof fetch must
		// not execute its core.gitProxy command with gateway privileges.
		git(["--git-dir", subGitDir, "config", "core.gitProxy", proxy]);
		git(["--git-dir", subGitDir, "remote", "set-url", "origin", "git://gajaeway.invalid/project.git"]);
		// Isolate this proof from the host's own url.*.insteadOf rewrites so the
		// git:// transport (and any proxy command) is actually exercised.
		const previousGlobal = process.env.GIT_CONFIG_GLOBAL;
		const globalConfig = join(f.directory, "empty-gitconfig");
		await writeFile(globalConfig, "");
		process.env.GIT_CONFIG_GLOBAL = globalConfig;
		try {
			persistJob(f.database, name, paths, "done", NOW - DAY - 1);
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(marker)).toBe(false);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			expect(existsSync(paths.worktreePath)).toBe(true);
		} finally {
			if (previousGlobal === undefined) delete process.env.GIT_CONFIG_GLOBAL;
			else process.env.GIT_CONFIG_GLOBAL = previousGlobal;
		}
	} finally {
		await f.close();
	}
});

test("reflog-only submodule commits block reclamation", async () => {
	const f = await fixture();
	try {
		const name = "submodule-reflog-only";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const recorded = git(["rev-parse", "HEAD"], subPath).trim();
		// Commit on a detached HEAD, then return to the recorded gitlink commit so
		// nothing but the HEAD reflog still names the unpublished commit.
		git(["checkout", "-q", "--detach", recorded], subPath);
		await writeFile(join(subPath, "reflog-only.txt"), "reflog only\n");
		git(["add", "reflog-only.txt"], subPath);
		git(["commit", "-q", "-m", "unpublished detached commit"], subPath);
		const reflogOnly = git(["rev-parse", "HEAD"], subPath).trim();
		git(["checkout", "-q", "--detach", recorded], subPath);
		expect(git(["status", "--porcelain"], subPath).trim()).toBe("");
		expect(git(["for-each-ref", "--format=%(objectname)"], subPath).split(/\r?\n/).includes(reflogOnly)).toBe(false);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(
			f.logs.some((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=nested_repository_history`)),
		).toBe(true);
	} finally {
		await f.close();
	}
});

test("nested-history proof retains the lane when its fetch exceeds the storage budget", async () => {
	const f = await fixture({ proofFetchMaxBytes: 1024 });
	try {
		const name = "submodule-proof-storage-limit";
		const paths = await managedWorktree(f, name);
		await addInitializedSubmodule(f, paths, name);
		// New source history arrives after the lane clone; the proof fetch must not
		// exhaust the temporary filesystem on a low-disk gateway.
		const subSrc = join(f.directory, `sub-src-${name}`);
		await writeFile(join(subSrc, "large.bin"), Buffer.alloc(256 * 1024, 7));
		git(["add", "large.bin"], subSrc);
		git(["commit", "-q", "-m", "large source history"], subSrc);
		persistJob(f.database, name, paths, "done", NOW - DAY - 1);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(
			f.logs.some(
				(line) =>
					line.startsWith(`lane_reclaim_skipped name=${name} reason=nested_repository_history`) &&
					line.includes("proof storage budget"),
			),
		).toBe(true);
	} finally {
		await f.close();
	}
});

test("restart finalization retains a quarantined worktree until its host is positively excluded", async () => {
	const f = await fixture();
	try {
		const name = "restart-host-live";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		markSavedReclaimIntent(f.database, name, head);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rename(paths.worktreePath, quarantinePath);
		f.sessionPort.setHostExited(SESSION_ID, false);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=session_writers_not_excluded`);
	} finally {
		await f.close();
	}
});

test("restart finalization revalidates quarantined worktree and index after writer exclusion", async () => {
	for (const kind of ["worktree", "index"] as const) {
		const f = await fixture();
		try {
			const name = `restart-quarantine-${kind}`;
			const paths = await managedWorktree(f, name);
			persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
			const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
			markSavedReclaimIntent(f.database, name, head);
			const quarantinePath = quarantinePathFor(paths.worktreePath);
			await rename(paths.worktreePath, quarantinePath);
			if (kind === "worktree") {
				await writeFile(join(quarantinePath, "late-writer.txt"), "late write\n");
			} else {
				await writeFile(join(quarantinePath, "staged.txt"), "staged\n");
				git(["add", "staged.txt"], quarantinePath);
				await rm(join(quarantinePath, "staged.txt"));
			}
			expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
			expect(existsSync(paths.worktreePath)).toBe(true);
			expect(existsSync(quarantinePath)).toBe(false);
			expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
			expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
			if (kind === "worktree") {
				expect(await readFile(join(paths.worktreePath, "late-writer.txt"), "utf8")).toBe("late write\n");
			}
		} finally {
			await f.close();
		}
	}
});

test("restart finalization revalidates nested unpublished history after writer exclusion", async () => {
	const f = await fixture();
	try {
		const name = "restart-submodule-late-branch";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		const subGitDir = git(["rev-parse", "--absolute-git-dir"], subPath).trim();
		const recordedHead = git(["rev-parse", "HEAD"], subPath).trim();
		const recordedBranch = git(["symbolic-ref", "--short", "HEAD"], subPath).trim();
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		markSavedReclaimIntent(f.database, name, head);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rename(paths.worktreePath, quarantinePath);
		const base = f.sessionPort.hostWritersExcluded.bind(f.sessionPort);
		let branchCommit = "";
		f.sessionPort.hostWritersExcluded = async (input) => {
			const quarantinedSub = join(quarantinePath, "mods", "sub");
			const subGit = (args: readonly string[]) =>
				git(["--git-dir", subGitDir, "--work-tree", quarantinedSub, ...args], quarantinedSub);
			subGit(["checkout", "-q", "-b", "lingering-local-only"]);
			await writeFile(join(quarantinedSub, "late.txt"), "lingering submodule work\n");
			subGit(["add", "late.txt"]);
			subGit(["commit", "-q", "-m", "lingering unpublished submodule commit"]);
			branchCommit = subGit(["rev-parse", "HEAD"]).trim();
			subGit(["checkout", "-q", recordedBranch]);
			expect(subGit(["rev-parse", "HEAD"]).trim()).toBe(recordedHead);
			expect(subGit(["status", "--porcelain"]).trim()).toBe("");
			return await base(input);
		};
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(paths.worktreePath)).toBe(true);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(
			f.logs.some((line) => line.startsWith(`lane_reclaim_skipped name=${name} reason=nested_repository_history`)),
		).toBe(true);
		expect(branchCommit).toMatch(/^[0-9a-f]{40}$/);
		const restoredSub = join(paths.worktreePath, "mods", "sub");
		expect(
			git(
				[
					"--git-dir",
					subGitDir,
					"--work-tree",
					restoredSub,
					"rev-parse",
					"--verify",
					"refs/heads/lingering-local-only^{commit}",
				],
				restoredSub,
			).trim(),
		).toBe(branchCommit);
	} finally {
		await f.close();
	}
});

test("restart finalization completes a clean reclaim after Git removed the worktree registration", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-clean";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		markSavedReclaimIntent(f.database, name, head);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rename(paths.worktreePath, quarantinePath);
		// Simulate a crash after `git worktree remove` deleted the admin registration
		// but before the quarantined bytes were deleted. The .git pointer is dangling.
		const removed = gitAllow(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		expect(removed.exitCode).toBe(0);
		expect(gitAllow(["worktree", "list", "--porcelain"], paths.repositoryPath).stdout).not.toContain(
			paths.worktreePath,
		);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
	} finally {
		await f.close();
	}
});

test("restart finalization never restores dirty quarantined bytes after Git removed the worktree registration", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-dirty";
		const paths = await managedWorktree(f, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		const head = git(["rev-parse", `refs/heads/${paths.branch}`], paths.repositoryPath).trim();
		markSavedReclaimIntent(f.database, name, head);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rename(paths.worktreePath, quarantinePath);
		await writeFile(join(quarantinePath, "late-writer.txt"), "late write\n");
		const removed = gitAllow(["worktree", "remove", "--", paths.worktreePath], paths.repositoryPath);
		expect(removed.exitCode).toBe(0);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		// Restoring would leave a checkout with a dangling .git pointer; retain the
		// quarantined bytes in place until the inconsistency is resolved manually.
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(existsSync(quarantinePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
	} finally {
		await f.close();
	}
});

test("restart finalization completes a clean submodule reclaim after Git removed the worktree registration", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-submodule";
		const paths = await managedWorktree(f, name);
		await addInitializedSubmodule(f, paths, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await crashReclaimAfterWorktreeRemove(f, paths, name);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		expect(existsSync(paths.worktreePath)).toBe(false);
		expect(existsSync(quarantinePath)).toBe(true);
		expect(gitAllow(["worktree", "list", "--porcelain"], paths.repositoryPath).stdout).not.toContain(
			paths.worktreePath,
		);
		expect(existsSync(reclaimAdminProofPathFor(paths.worktreePath))).toBe(true);
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
		expect(existsSync(reclaimAdminProofPathFor(paths.worktreePath))).toBe(false);
	} finally {
		await f.close();
	}
});

test("deletion-phase recovery completes when partial quarantine cleanup removed a submodule .git pointer", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-submodule-partial-delete";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await crashReclaimAfterWorktreeRemove(f, paths, name);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		expect(subPath).toBe(join(paths.worktreePath, "mods", "sub"));
		expect(existsSync(join(quarantinePath, "mods", "sub", ".git"))).toBe(true);
		expect(existsSync(reclaimAdminProofPathFor(paths.worktreePath))).toBe(true);
		await rm(join(quarantinePath, "mods", "sub", ".git"));
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimDeletingAt = new Date(NOW).toISOString();
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(1);
		expect(existsSync(quarantinePath)).toBe(false);
		expect(savedJob(f.database, name).reclaimedAt).toBe(new Date(NOW).toISOString());
		expect(existsSync(reclaimAdminProofPathFor(paths.worktreePath))).toBe(false);
	} finally {
		await f.close();
	}
});

test("deletion-phase recovery rejects a missing submodule .git pointer without proof metadata", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-submodule-partial-delete-no-proof";
		const paths = await managedWorktree(f, name);
		await addInitializedSubmodule(f, paths, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await crashReclaimAfterWorktreeRemove(f, paths, name);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await rm(join(quarantinePath, "mods", "sub", ".git"));
		await rm(reclaimAdminProofPathFor(paths.worktreePath), { recursive: true, force: true });
		rewriteSavedJobJson(f.database, name, (raw) => {
			raw.reclaimDeletingAt = new Date(NOW).toISOString();
		});
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(quarantinePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
	} finally {
		await f.close();
	}
});

test("post-unregister submodule recovery still rejects tampered quarantined bytes", async () => {
	const f = await fixture();
	try {
		const name = "post-unregister-submodule-dirty";
		const paths = await managedWorktree(f, name);
		const subPath = await addInitializedSubmodule(f, paths, name);
		persistJob(f.database, name, paths, "done", NOW - 2 * DAY);
		await crashReclaimAfterWorktreeRemove(f, paths, name);
		const quarantinePath = quarantinePathFor(paths.worktreePath);
		await writeFile(join(quarantinePath, "mods", "sub", "keep.txt"), "tampered\n");
		expect(subPath).toBe(join(paths.worktreePath, "mods", "sub"));
		expect(await f.governor.reclaimTerminalWorktrees(NOW)).toBe(0);
		expect(existsSync(quarantinePath)).toBe(true);
		expect(savedJob(f.database, name).reclaimedAt).toBeUndefined();
		expect(f.logs).toContain(`lane_reclaim_skipped name=${name} reason=dirty`);
		// Retain proof data while quarantined bytes still need verification.
		expect(existsSync(reclaimAdminProofPathFor(paths.worktreePath))).toBe(true);
	} finally {
		await f.close();
	}
});

test("lane-reclaimer git fixture supplies committer identity without repository configuration", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-git-identity-"));
	try {
		git(["init", "--initial-branch=main"], directory);
		await writeFile(join(directory, "fixture.txt"), "fixture\n");
		git(["add", "fixture.txt"], directory);
		git(["commit", "-m", "fixture commit"], directory);
		expect(git(["log", "-1", "--format=%s"], directory).trim()).toBe("fixture commit");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
