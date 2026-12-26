import { Database } from "bun:sqlite";
import { afterEach, expect, spyOn, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MemoryClosureQueue } from "../src/memory/closure";
import {
	appendDaily,
	CorpusWriter,
	initializeMemory,
	memoryGit,
	memoryGitVerbatim,
	memoryRoot,
} from "../src/memory/doctrine";
import { validateMemory } from "../src/memory/validator";
import { Store } from "../src/store";

let home = "";
let database: Store | undefined;
afterEach(async () => {
	database?.close();
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

test("serializes concurrent memory mutations into receipted linear commits", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-"));
	database = await Store.open(join(home, "gateway.db"));
	const queue = new MemoryClosureQueue(database, home);
	await queue.initialize();
	await Promise.all(
		Array.from({ length: 20 }, (_, index) =>
			Promise.resolve(
				queue.enqueue({
					kind: "daily_capture",
					originRefJson: `{"n":${index}}`,
					userText: `user ${index}`,
					replyText: `reply ${index}`,
				}),
			),
		),
	);
	await queue.drain();
	const intents = database.memory.rows();
	expect(intents).toHaveLength(20);
	expect(intents.every((intent) => intent.state === "receipted")).toBe(true);
	const mutationCommits = await memoryGit(memoryRoot(home), ["log", "--format=%H", "--grep", "Gajaeway-Mutation-Id:"]);
	expect(mutationCommits.split("\n").filter(Boolean)).toHaveLength(20);
	expect(await validateMemory(memoryRoot(home))).toEqual([]);
});
test("a closure commit tracks every axis, not only the capture axis", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-"));
	database = await Store.open(join(home, "gateway.db"));
	const queue = new MemoryClosureQueue(database, home);
	await queue.initialize();
	const root = memoryRoot(home);

	// Curated material a persona writes between two captures: an append-only
	// reflection and a routable ops rule. Neither lives under the capture axis.
	await mkdir(join(root, "ops/rules"), { recursive: true });
	await writeFile(join(root, "reflections/2026-08-27.md"), "# drift\n\nStage the whole corpus.\n");
	await writeFile(join(root, "ops/rules/staging.md"), "# staging\n\nCommit every axis.\n");

	queue.enqueue({ kind: "daily_capture", originRefJson: "{}", userText: "u", replyText: "r" });
	await queue.drain();

	const tracked = (await memoryGit(root, ["ls-files"])).split("\n").filter(Boolean);
	expect(tracked).toContain("reflections/2026-08-27.md");
	expect(tracked).toContain("ops/rules/staging.md");
	// And the corpus is clean: nothing was left behind as an uncommitted change.
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
});

test("a failing memory intent is contained at the worker and later intents still close (#227)", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-"));
	database = await Store.open(join(home, "gateway.db"));
	const queue = new MemoryClosureQueue(database, home);
	await queue.initialize();

	const broken = crypto.randomUUID();
	database!.transaction((tx) =>
		database!.memory.createIntent(tx, { id: broken, kind: "daily_capture", payloadJson: "{}" }),
	);
	queue.enqueueExistingId(broken);
	const good = queue.enqueue({ kind: "daily_capture", originRefJson: "{}", userText: "u", replyText: "r" });

	// Before the fix the rejected tail was an unhandled rejection (gateway exit)
	// and the good intent behind it never ran.
	await queue.drain();
	expect(queue.failures).toBe(1);
	const states = new Map(database.memory.rows().map((row) => [row.id, row.state]));
	expect(states.get(good)).toBe("receipted");
	// The failed intent stays non-terminal so boot recovery retries it.
	expect(states.get(broken)).toBe("queued");
});

test("a rejected memory git commit is contained, keeps its reason, and later intents still close (#192)", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-"));
	database = await Store.open(join(home, "gateway.db"));
	const queue = new MemoryClosureQueue(database, home);
	await queue.initialize();
	const root = memoryRoot(home);

	// A hook that rejects one commit and then gets out of the way, the way a
	// transient hook/index fault does live.
	const hooks = join(root, ".git", "hooks");
	await mkdir(hooks, { recursive: true });
	const hook = join(hooks, "pre-commit");
	await writeFile(
		hook,
		`#!/bin/sh\nif [ ! -e "${hook}.fired" ]; then : > "${hook}.fired"; echo 'hook says no' >&2; exit 1; fi\nexit 0\n`,
	);
	await chmod(hook, 0o755);

	const errors: string[] = [];
	const original = console.error;
	console.error = (...parts: unknown[]) => {
		errors.push(parts.map(String).join(" "));
	};
	let rejected: string;
	let good: string;
	try {
		rejected = queue.enqueue({ kind: "daily_capture", originRefJson: "{}", userText: "u1", replyText: "r1" });
		good = queue.enqueue({ kind: "daily_capture", originRefJson: "{}", userText: "u2", replyText: "r2" });
		await queue.drain();
	} finally {
		console.error = original;
	}

	// The process is alive (we are still running), the git failure was recorded
	// with its reason, and the queue moved on to the next intent.
	expect(queue.failures).toBe(1);
	const states = new Map(database.memory.rows().map((row) => [row.id, row.state]));
	expect(states.get(rejected)).toBe("written");
	expect(states.get(good)).toBe("receipted");
	const report = errors.find((line) => line.includes(`memory intent ${rejected} failed`));
	expect(report).toContain("memory git commit failed (exit 1, argv: git commit -m");
	expect(report).toContain("hook says no");
});

async function seedReceiptedCapture(database: Store, home: string): Promise<string> {
	const queue = new MemoryClosureQueue(database, home);
	await queue.initialize();
	const id = queue.enqueue({ kind: "daily_capture", originRefJson: "{}", userText: "seed", replyText: "seed" });
	await queue.drain();
	expect(database.memory.get(id)?.state).toBe("receipted");
	return id;
}

test("issue #1013: deleting the capture before commit restores it from the intent snapshot", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-delete-source-"));
	database = await Store.open(join(home, "gateway.db"));
	await seedReceiptedCapture(database, home);
	const root = memoryRoot(home);
	const daily = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	const queue = new MemoryClosureQueue(database, home, {
		afterWrite: async () => {
			await rm(daily, { force: true });
		},
	});
	await queue.initialize();
	const id = queue.enqueue({
		kind: "daily_capture",
		originRefJson: "{}",
		userText: "snapshot survives source deletion",
		replyText: "reply survives source deletion",
	});
	await queue.drain();
	expect(await readFile(daily, "utf8")).toContain("snapshot survives source deletion");
	expect(database.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.split("\n").filter(Boolean)).toHaveLength(1);
});

test("issue #1013: rewriting the capture before commit recovers from the intent snapshot on boot", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-rewrite-source-"));
	database = await Store.open(join(home, "gateway.db"));
	await seedReceiptedCapture(database, home);
	const root = memoryRoot(home);
	const daily = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	const queue = new MemoryClosureQueue(database, home, {
		afterWrite: async () => {
			await memoryGit(root, ["checkout", "--", "."]);
		},
	});
	await queue.initialize();
	const id = queue.enqueue({
		kind: "daily_capture",
		originRefJson: "{}",
		userText: "snapshot survives source rewrite",
		replyText: "reply survives source rewrite",
	});
	await queue.drain();
	if (database.memory.get(id)?.state !== "receipted") {
		const boot = new MemoryClosureQueue(database, home);
		await boot.initialize();
	}
	expect(await readFile(daily, "utf8")).toContain("snapshot survives source rewrite");
	expect(database.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.split("\n").filter(Boolean)).toHaveLength(1);
});

test("issue #1013: missing content quarantine records the reference and intent age", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-quarantine-diagnostics-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "quarantine-diagnostics";
	const daily = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	db.transaction((tx) =>
		db.memory.createIntent(tx, {
			id,
			kind: "daily_capture",
			payloadJson: JSON.stringify({ originRefJson: "{}", userText: "kept", replyText: "reply" }),
		}),
	);
	await appendDaily(root, "{}", "kept", "reply", id);
	db.transaction((tx) => db.memory.update(tx, id, "written"));
	const commit = spyOn(CorpusWriter.prototype, "commit").mockResolvedValue(undefined);
	const warning = spyOn(console, "warn").mockImplementation(() => {});
	try {
		await new MemoryClosureQueue(db, home).initialize();
		const row = db.memory.get(id);
		expect(row?.state).toBe("quarantined");
		expect(row?.quarantine_reason).toContain(`reference=daily/${new Date().toISOString().slice(0, 10)}.md`);
		expect(row?.quarantine_reason).toMatch(/age_ms=\d+/);
		expect(warning.mock.calls[0]?.[0]).toMatch(/age_ms=\d+/);
	} finally {
		commit.mockRestore();
		warning.mockRestore();
	}
	expect(await readFile(daily, "utf8")).toContain("kept");
});

test("issue #1013: periodic redrive retries quarantined intents from their snapshotted payload", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-redrive-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "redrive-quarantined";
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "daily_capture",
			payloadJson: JSON.stringify({
				originRefJson: "{}",
				userText: "redrive snapshot content",
				replyText: "redrive reply",
			}),
		});
		db.memory.quarantine(tx, id, "Error: memory intent redrive-quarantined content not found");
	});
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(db.memory.get(id)?.state).toBe("quarantined");
	expect(await queue.redriveQuarantined()).toBe(1);
	expect(db.memory.get(id)).toMatchObject({ state: "receipted" });
	const daily = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	expect(await readFile(daily, "utf8")).toContain("redrive snapshot content");
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.split("\n").filter(Boolean)).toHaveLength(1);
});

test("issue #1013: redrive with commit evidence does not rematerialize a rotated capture", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-redrive-committed-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "redrive-committed";
	const payload = {
		originRefJson: "{}",
		userText: "already committed capture",
		replyText: "reply",
	};
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "daily_capture",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.quarantine(tx, id, "Error: transient commit failure");
	});
	const daily = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("Memory mutation", `Gajaeway-Mutation-Id: ${id}`);

	// The capture is rotated out after the mutation commit landed.
	await writeFile(daily, "# rotated\n");
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("rotate daily capture");
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");

	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(await queue.redriveQuarantined()).toBe(1);
	expect(db.memory.get(id)).toMatchObject({ state: "receipted" });
	// The rotated capture must not be re-appended, and the corpus stays clean.
	expect(await readFile(daily, "utf8")).toBe("# rotated\n");
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.split("\n").filter(Boolean)).toHaveLength(1);
});

test("issue #1013: ignored untracked capture is quarantined instead of an empty trailer commit", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-ignored-capture-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "ignored-capture";
	const payload = { originRefJson: "{}", userText: "ignored capture content", replyText: "ignored reply" };
	const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	await writeFile(join(root, ".gitignore"), `${capture.split("/")[0]}/\n`);
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("other writer commits regenerated map");
	expect(await memoryGit(root, ["ls-files"])).not.toContain(capture);
	expect(await readFile(join(root, capture), "utf8")).toContain(`- intent-id: ${id}`);
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "daily_capture",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});
	const before = await memoryGit(root, ["rev-parse", "HEAD"]);
	const warning = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
		expect(db.memory.get(id)?.quarantine_reason).toContain("content not found");
		expect(db.memory.get(id)?.quarantine_reason).toContain(`reference=${capture}`);
		expect(await queue.redriveQuarantined()).toBe(0);
		expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
	} finally {
		warning.mockRestore();
	}
	expect(await memoryGit(root, ["rev-parse", "HEAD"])).toBe(before);
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.trim()).toBe("");
});

test("issue #1013: redrive cannot receipt an ignored capture through an unrelated commit", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-ignored-redrive-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "ignored-capture-redrive";
	const payload = { originRefJson: "{}", userText: "ignored redrive content", replyText: "ignored redrive reply" };
	const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	await writeFile(join(root, ".gitignore"), `${capture.split("/")[0]}/\n`);
	await mkdir(join(root, "ops"), { recursive: true });
	await writeFile(join(root, "ops", "notes.md"), "# baseline\n");
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("other writer commits baseline corpus");
	expect(await memoryGit(root, ["ls-files"])).not.toContain(capture);
	const before = (await memoryGit(root, ["rev-parse", "HEAD"])).trim();
	// The quarantine came from a transient failure, so redrive retries it. An
	// unrelated tracked corpus edit is unstaged when redrive stages everything.
	await writeFile(join(root, "ops", "notes.md"), "# unrelated tracked edit\n");
	db.transaction((tx) => {
		db.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson: JSON.stringify(payload) });
		db.memory.update(tx, id, "written");
		db.memory.quarantine(tx, id, "Error: transient commit failure");
	});
	const warning = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
		expect(await queue.redriveQuarantined()).toBe(0);
	} finally {
		warning.mockRestore();
	}
	// The ignored capture exists only in the worktree, so no commit may carry the
	// trailer recovery would later trust as durable evidence.
	expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
	expect(db.memory.get(id)?.quarantine_reason).toContain("content not found");
	expect((await memoryGit(root, ["rev-parse", "HEAD"])).trim()).toBe(before);
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.trim()).toBe("");
	expect(await memoryGit(root, ["ls-files"])).not.toContain(capture);
	expect(await readFile(join(root, capture), "utf8")).toContain(`- intent-id: ${id}`);
	// The unrelated edit was staged by the attempt, but never committed under a
	// trailer for a capture the commit does not contain.
	const staged = await memoryGit(root, ["diff", "--cached", "--name-only"]);
	expect(staged).toContain("ops/notes.md");
	expect(staged).not.toContain(capture);
});

test("issue #1013: initial append and restore keep the admission timestamp", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-original-time-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const queued = "original-time-queued";
	const restored = "original-time-restored";
	const queuedAt = "2026-12-18T23:40:00.000Z";
	const restoredAt = "2026-12-19T23:50:00.000Z";
	const queuedPayload = { originRefJson: "{}", userText: "queued capture", replyText: "queued reply" };
	const restoredPayload = { originRefJson: "{}", userText: "restored capture", replyText: "restored reply" };
	db.transaction((tx) => {
		db.memory.createIntent(tx, { id: queued, kind: "daily_capture", payloadJson: JSON.stringify(queuedPayload) });
		db.memory.createIntent(tx, { id: restored, kind: "daily_capture", payloadJson: JSON.stringify(restoredPayload) });
		db.memory.update(tx, restored, "written");
	});
	// Admission persists created_at; a later append or restore must file the entry
	// under that event time, not under the clock of the day recovery happens to run.
	const raw = new Database(join(home, "gateway.db"));
	try {
		raw.run("UPDATE memory_intents SET created_at = ?, updated_at = ? WHERE id = ?", [queuedAt, queuedAt, queued]);
		raw.run("UPDATE memory_intents SET created_at = ?, updated_at = ? WHERE id = ?", [
			restoredAt,
			restoredAt,
			restored,
		]);
	} finally {
		raw.close();
	}
	expect(db.memory.get(queued)?.created_at).toBe(queuedAt);
	expect(db.memory.get(restored)?.created_at).toBe(restoredAt);

	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(db.memory.get(queued)).toMatchObject({ state: "receipted", quarantine_reason: null });
	expect(db.memory.get(restored)).toMatchObject({ state: "receipted", quarantine_reason: null });

	const queuedDaily = join(root, "daily", "2026-12-18.md");
	const restoredDaily = join(root, "daily", "2026-12-19.md");
	const queuedBody = await readFile(queuedDaily, "utf8");
	const restoredBody = await readFile(restoredDaily, "utf8");
	expect(queuedBody).toContain(`## ${queuedAt}`);
	expect(queuedBody).toContain("- user: queued capture");
	expect(restoredBody).toContain(`## ${restoredAt}`);
	expect(restoredBody).toContain("- user: restored capture");
	for (const [id, expectedPath] of [
		[queued, "daily/2026-12-18.md"],
		[restored, "daily/2026-12-19.md"],
	] as const) {
		const commit = (
			await memoryGit(root, ["log", "--format=%H", "-1", "--grep", `Gajaeway-Mutation-Id: ${id}`])
		).trim();
		expect(commit).not.toBe("");
		const changed = await memoryGit(root, ["diff-tree", "--root", "--no-commit-id", "--name-only", "-r", commit]);
		expect(changed).toContain(expectedPath);
	}
	const today = join(root, "daily", `${new Date().toISOString().slice(0, 10)}.md`);
	if (today !== queuedDaily && today !== restoredDaily) {
		const todayBody = await readFile(today, "utf8").catch(() => "");
		expect(todayBody).not.toContain("queued capture");
		expect(todayBody).not.toContain("restored capture");
	}
});

test("issue #1013: inline marker text cannot certify a missing intent entry", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-inline-marker-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "monitor-event-intent:inline-collision";
	const payload = {
		originRefJson: JSON.stringify({ platform: "discord", kind: "dm", conversationId: "c1" }),
		userText: "intended capture",
		replyText: "intended reply",
	};
	const capture = await appendDaily(root, "{}", `unrelated chat - intent-id: ${id}`, "unrelated reply");
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("unrelated capture");
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "monitor-event",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});

	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const body = await readFile(join(root, capture), "utf8");
	const lines = body.split("\n");
	expect(lines).toContain(`- user: unrelated chat - intent-id: ${id}`);
	expect(lines).toContain(`- user: intended capture`);
	expect(lines).toContain(`- intent-id: ${id}`);
	const commit = (await memoryGit(root, ["log", "--format=%H", "-1", "--grep", `Gajaeway-Mutation-Id: ${id}`])).trim();
	expect(commit).not.toBe("");
	const changed = await memoryGit(root, ["diff-tree", "--no-commit-id", "--name-only", "-r", commit]);
	expect(changed).toContain(capture);
});

test("issue #1013: committed inline marker cannot authorize an empty trailer commit", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-committed-marker-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "monitor-event-intent:committed-collision";
	const payload = { originRefJson: "{}", userText: "intended capture", replyText: "intended reply" };
	await mkdir(join(root, "ops"), { recursive: true });
	await writeFile(
		join(root, "ops", "notes.md"),
		`## 2026-12-20T00:00:00.000Z\n\n- origin: {}\n- user: unrelated chat - intent-id: ${id}\n- reply: unrelated\n`,
	);
	await writeFile(join(root, ".gitignore"), "daily/\n");
	const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("other writer commits corpus and map");
	expect(await memoryGit(root, ["ls-files"])).not.toContain(capture);
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "monitor-event",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});
	const before = await memoryGit(root, ["rev-parse", "HEAD"]);
	const warning = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
		expect(db.memory.get(id)?.quarantine_reason).toContain("content not found");
	} finally {
		warning.mockRestore();
	}
	expect(await memoryGit(root, ["rev-parse", "HEAD"])).toBe(before);
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.trim()).toBe("");
});

test("issue #1013: committed capture at a non-ASCII path verifies despite Git path quoting", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-committed-unicode-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "monitor-event-intent:committed-unicode";
	const payload = { originRefJson: "{}", userText: "intended capture", replyText: "intended reply" };
	// Rotation moved the capture to a non-ASCII filename, and the writer that
	// committed it carried no mutation trailer: the entry exists only in HEAD.
	await mkdir(join(root, "daily"), { recursive: true });
	await writeFile(
		join(root, "daily", "보관.md"),
		`## 2026-12-20T00:00:00.000Z\n\n- origin: {}\n- intent-id: ${id}\n- user: intended capture\n- reply: intended reply\n`,
	);
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("rotation renames the capture");
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "monitor-event",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	// Git C-quotes a non-ASCII filename by default; a quoted name is not the path
	// `git show` accepts, so the committed entry was read as absent and the intent
	// stayed quarantined on every redrive.
	expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
	expect(commits.trim()).not.toBe("");
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
});

// Git's stdout is trimmed on the way out of memoryGit, which is wrong for blob
// content: an empty reply leaves a trailing `- reply: ` space and a reply ending in
// a space carries it as data, so a trimmed read can never match the entry it came from.
for (const [label, replyText] of [
	["an empty reply", ""],
	["a reply ending in spaces", "trailing spaces  "],
] as const) {
	test(`issue #1013: committed capture with ${label} verifies without trimming the blob`, async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-memory-committed-whitespace-"));
		const root = await initializeMemory(home);
		const db = await Store.open(join(home, "gateway.db"));
		database = db;
		const id = `monitor-event-intent:committed-whitespace-${replyText === "" ? "empty" : "trailing"}`;
		const payload = { originRefJson: "{}", userText: "intended capture", replyText };
		// The entry is committed by another writer, with no mutation trailer, and it is
		// the last entry of the file, so only the exact tail can match it.
		await mkdir(join(root, "daily"), { recursive: true });
		await writeFile(
			join(root, "daily", "2026-12-20.md"),
			`## 2026-12-20T00:00:00.000Z\n\n- origin: {}\n- intent-id: ${id}\n- user: intended capture\n- reply: ${replyText}\n`,
		);
		await memoryGit(root, ["add", "--all", "."]);
		await new CorpusWriter(root).commit("other writer commits corpus and map");
		db.transaction((tx) => {
			db.memory.createIntent(tx, { id, kind: "monitor-event", payloadJson: JSON.stringify(payload) });
			db.memory.update(tx, id, "written");
		});
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
		const commits = await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]);
		expect(commits.trim()).not.toBe("");
	});
}

test("issue #1013: a capture rotated away before commit is not appended twice", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-rotation-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const payload = { originRefJson: "{}", userText: "rotated capture", replyText: "rotated reply" };
	let appended = "";
	let rotated = "";
	const queue = new MemoryClosureQueue(db, home, {
		afterWrite: async () => {
			// Rotation between the append and the commit, as a curator would do it.
			const dir = join(root, "daily");
			const [name] = (await readdir(dir)).filter((entry) => entry.endsWith(".md"));
			appended = join(dir, name);
			rotated = join(dir, "보관.md");
			await rename(appended, rotated);
		},
	});
	await queue.initialize();
	const id = queue.enqueue({ kind: "daily_capture", ...payload });
	await queue.drain();
	expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const marker = `- intent-id: ${id}`;
	expect((await readFile(rotated, "utf8")).split(marker)).toHaveLength(2);
	// The stale appendDaily path must not be recreated with a second copy of the entry.
	expect(await readFile(appended, "utf8").catch(() => "")).not.toContain(marker);
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
});

test("issue #1013: unreadable corpus file leaves redrive row quarantined and later rows continue", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-redrive-unreadable-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const blocked = "a-redrive-blocked";
	const later = "z-redrive-later";
	const blockedPayload = { originRefJson: "{}", userText: "blocked capture", replyText: "blocked reply" };
	const laterPayload = { originRefJson: "{}", userText: "later capture", replyText: "later reply" };
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id: blocked,
			kind: "daily_capture",
			payloadJson: JSON.stringify(blockedPayload),
		});
		db.memory.quarantine(tx, blocked, "Error: original quarantine");
		db.memory.createIntent(tx, {
			id: later,
			kind: "daily_capture",
			payloadJson: JSON.stringify(laterPayload),
		});
	});
	await appendDaily(root, laterPayload.originRefJson, laterPayload.userText, laterPayload.replyText, later);
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("Memory mutation", `Gajaeway-Mutation-Id: ${later}`);
	db.transaction((tx) => db.memory.quarantine(tx, later, "Error: transient commit failure"));
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	const unreadable = join(root, "daily", "9999-12-31.md");
	await writeFile(unreadable, "# unreadable\n");
	await chmod(unreadable, 0o000);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...parts: unknown[]) => {
		errors.push(parts.map(String).join(" "));
	};
	try {
		expect(await queue.redriveQuarantined()).toBe(1);
	} finally {
		console.error = originalError;
		await chmod(unreadable, 0o600);
	}
	expect(db.memory.get(blocked)).toMatchObject({
		state: "quarantined",
		quarantine_reason: "Error: original quarantine",
	});
	expect(errors.some((line) => line.includes(`${blocked} redrive preflight failed`))).toBe(true);
	expect(db.memory.get(later)).toMatchObject({ state: "receipted" });
});

test("issue #1013: a failed redrive preflight backs off instead of retrying every sweep", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-redrive-backoff-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "redrive-backoff";
	const payload = { originRefJson: "{}", userText: "backoff capture", replyText: "backoff reply" };
	db.transaction((tx) => {
		db.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson: JSON.stringify(payload) });
		db.memory.quarantine(tx, id, "Error: original quarantine");
	});
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	const unreadable = join(root, "daily", "9999-12-31.md");
	await writeFile(unreadable, "# unreadable\n");
	await chmod(unreadable, 0o000);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...parts: unknown[]) => {
		errors.push(parts.map(String).join(" "));
	};
	try {
		// The unreadable corpus makes preflight fail before the row is requeued.
		expect(await queue.redriveQuarantined()).toBe(0);
		const afterFirst = db.memory.get(id);
		expect(afterFirst).toMatchObject({
			state: "quarantined",
			quarantine_reason: "Error: original quarantine",
			attempts: 1,
		});
		const firstUpdated = Date.parse(afterFirst!.updated_at);
		// Inside the first backoff window the sweep must not reach preflight again.
		expect(await queue.redriveQuarantined(firstUpdated + 59_999)).toBe(0);
		expect(db.memory.get(id)?.attempts).toBe(1);
		// After the window the failure is retried and the delay doubles.
		expect(await queue.redriveQuarantined(firstUpdated + 60_000)).toBe(0);
		const afterSecond = db.memory.get(id);
		expect(afterSecond).toMatchObject({ state: "quarantined", attempts: 2 });
		const secondUpdated = Date.parse(afterSecond!.updated_at);
		expect(await queue.redriveQuarantined(secondUpdated + 119_999)).toBe(0);
		expect(db.memory.get(id)?.attempts).toBe(2);
	} finally {
		console.error = originalError;
		await chmod(unreadable, 0o600);
	}
	expect(errors.filter((line) => line.includes(`${id} redrive preflight failed`))).toHaveLength(2);
});

test("issue #1013: a pre-commit hook removing the checked capture cannot receipt a trailer commit", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-hook-removes-capture-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "hook-removes-capture";
	const payload = { originRefJson: "{}", userText: "hook capture", replyText: "hook reply" };
	const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	const hooks = join(root, ".git", "hooks");
	await mkdir(hooks, { recursive: true });
	const hook = join(hooks, "pre-commit");
	// The hook mutates the index after the staged-content guard ran, so the commit
	// git records can carry the intent trailer while omitting the capture.
	await writeFile(hook, `#!/bin/sh\ngit rm -q --cached -- "${capture}"\nrm -f -- "${capture}"\nexit 0\n`);
	await chmod(hook, 0o755);
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "daily_capture",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});
	const warning = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "quarantined" });
		expect(db.memory.get(id)?.quarantine_reason).toContain("content not found");
		// A trailer whose tree lacks the capture is not evidence: restart and redrive
		// restore the capture from the payload and verify a new commit, and this hook
		// removes it again, so the intent still never receipts from the bad trailer.
		const boot = new MemoryClosureQueue(db, home);
		await boot.initialize();
		expect(db.memory.get(id)?.state).toBe("quarantined");
		expect(await boot.redriveQuarantined(Date.now() + 3_600_000)).toBe(0);
		expect(db.memory.get(id)?.state).toBe("quarantined");
		expect(db.memory.get(id)?.quarantine_reason).toContain("content not found");
	} finally {
		warning.mockRestore();
	}
});

for (const state of ["written", "committed"] as const) {
	test(`issue #1013: base-era interruption in ${state} recovers a trailer commit that omitted the capture`, async () => {
		home = await mkdtemp(join(tmpdir(), `gajaeway-memory-base-era-${state}-`));
		const root = await initializeMemory(home);
		const db = await Store.open(join(home, "gateway.db"));
		database = db;
		const id = `base-era-capture-${state}`;
		const payload = { originRefJson: "{}", userText: `base-era ${state} capture`, replyText: "base reply" };
		const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
		// Base closure staged every file and committed under the intent trailer while
		// the capture axis was still ignored, so the trailer-bearing commit never held
		// the capture. The process died before receipting the intent.
		await writeFile(join(root, ".gitignore"), `${capture.split("/")[0]}/\n`);
		await mkdir(join(root, "ops"), { recursive: true });
		await writeFile(join(root, "ops", "notes.md"), "# baseline\n");
		await memoryGit(root, ["add", "--all", "."]);
		await new CorpusWriter(root).commit("other writer commits baseline corpus");
		await writeFile(join(root, "ops", "notes.md"), "# base-era unrelated edit\n");
		await memoryGit(root, ["add", "--all", "."]);
		const falseTrailer = await new CorpusWriter(root).commit("Memory mutation", `Gajaeway-Mutation-Id: ${id}`);
		if (!falseTrailer) throw new Error("expected a base-era trailer commit");
		expect(
			(await memoryGitVerbatim(root, ["ls-tree", "-r", "-z", "--name-only", falseTrailer])).split("\0"),
		).not.toContain(capture);
		db.transaction((tx) => {
			db.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson: JSON.stringify(payload) });
			db.memory.update(tx, id, state);
		});
		// The operator repairs the corpus (the capture axis is tracked again) before
		// starting head, whose recovery must not treat the base trailer as evidence.
		await rm(join(root, ".gitignore"));
		const queue = new MemoryClosureQueue(db, home);
		await queue.initialize();
		expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
		const commits = (await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]))
			.split("\n")
			.filter(Boolean);
		// The invalid trailer is kept as history; closure is proven by a new commit.
		expect(commits).toHaveLength(2);
		expect(commits[0]).not.toBe(falseTrailer);
		const recovered = await memoryGitVerbatim(root, ["ls-tree", "-r", "-z", "--name-only", commits[0]]);
		expect(recovered.split("\0")).toContain(capture);
		expect(await readFile(join(root, capture), "utf8")).toContain(`- intent-id: ${id}`);
		expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
	});
}

test("issue #1013: redrive recovers a base-era trailer commit whose tree omits the capture", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-base-false-trailer-redrive-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "base-era-false-trailer-redrive";
	const payload = { originRefJson: "{}", userText: "recovered base capture", replyText: "base reply" };
	const capture = await appendDaily(root, payload.originRefJson, payload.userText, payload.replyText, id);
	await writeFile(join(root, ".gitignore"), `${capture.split("/")[0]}/\n`);
	await mkdir(join(root, "ops"), { recursive: true });
	await writeFile(join(root, "ops", "notes.md"), "# baseline\n");
	await memoryGit(root, ["add", "--all", "."]);
	await new CorpusWriter(root).commit("other writer commits baseline corpus");
	await writeFile(join(root, "ops", "notes.md"), "# base-era unrelated edit\n");
	await memoryGit(root, ["add", "--all", "."]);
	const falseTrailer = await new CorpusWriter(root).commit("Memory mutation", `Gajaeway-Mutation-Id: ${id}`);
	if (!falseTrailer) throw new Error("expected a base-era trailer commit");
	db.transaction((tx) => {
		db.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson: JSON.stringify(payload) });
		db.memory.update(tx, id, "written");
		db.memory.quarantine(tx, id, "Error: base-era failure");
	});
	await rm(join(root, ".gitignore"));
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(db.memory.get(id)?.state).toBe("quarantined");
	expect(await queue.redriveQuarantined()).toBe(1);
	expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const commits = (await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${id}`]))
		.split("\n")
		.filter(Boolean);
	expect(commits).toHaveLength(2);
	expect(commits[0]).not.toBe(falseTrailer);
	const recovered = await memoryGitVerbatim(root, ["ls-tree", "-r", "-z", "--name-only", commits[0]]);
	expect(recovered.split("\0")).toContain(capture);
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
});

test("issue #1013: staged capture at a root path starting with a space is found by index lookup", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-memory-leading-space-path-"));
	const root = await initializeMemory(home);
	const db = await Store.open(join(home, "gateway.db"));
	database = db;
	const id = "monitor-event-intent:leading-space";
	const payload = { originRefJson: "{}", userText: "intended capture", replyText: "intended reply" };
	const path = " capture.md";
	await writeFile(
		join(root, path),
		`## 2026-12-20T00:00:00.000Z\n\n- origin: {}\n- intent-id: ${id}\n- user: intended capture\n- reply: intended reply\n`,
	);
	await memoryGit(root, ["add", "--all", "."]);
	expect(await memoryGit(root, ["ls-files", "--", path])).not.toBe("");
	db.transaction((tx) => {
		db.memory.createIntent(tx, {
			id,
			kind: "monitor-event",
			payloadJson: JSON.stringify(payload),
		});
		db.memory.update(tx, id, "written");
	});
	const queue = new MemoryClosureQueue(db, home);
	await queue.initialize();
	expect(db.memory.get(id)).toMatchObject({ state: "receipted", quarantine_reason: null });
	const commit = (await memoryGit(root, ["log", "--format=%H", "-1", "--grep", `Gajaeway-Mutation-Id: ${id}`])).trim();
	expect(commit).not.toBe("");
	const tree = await memoryGitVerbatim(root, ["ls-tree", "-r", "-z", "--name-only", commit]);
	expect(tree.split("\0")).toContain(path);
	expect((await memoryGit(root, ["status", "--porcelain"])).trim()).toBe("");
});

test("batched closure commits an intent scheduled twice only once", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-batch-dedupe-"));
	const store = await Store.open(join(directory, "gateway.db"));
	try {
		const batched = new MemoryClosureQueue(store, directory, { maxBatchSize: 64 });
		await batched.initialize();
		const id = batched.enqueue({
			kind: "daily_capture",
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "c1" }),
			userText: "scheduled twice",
			replyText: "once",
		});
		batched.enqueueExistingId(id);
		await batched.drain();
		expect(batched.failures).toBe(0);
		expect(store.memory.get(id)).toMatchObject({ state: "receipted", attempts: 1 });
		const daily = await memoryGit(join(directory, "memory"), ["grep", "-c", "scheduled twice", "HEAD", "--", "daily"]);
		expect(daily.trim().split("\n")).toHaveLength(1);
		expect(daily.trim()).toEndWith(":1");
	} finally {
		store.close();
		await rm(directory, { recursive: true, force: true });
	}
});
