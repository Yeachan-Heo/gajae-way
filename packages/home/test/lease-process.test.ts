import { afterEach, beforeEach, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, acquirePathGuard, leaseHeld } from "../src/index";

const FIXTURE = join(import.meta.dir, "fixtures", "hold-lease.ts");
const PATH_GUARD_FIXTURE = join(import.meta.dir, "fixtures", "hold-path-guard.ts");
let home: string;
const spawned: number[] = [];

beforeEach(async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-lease-proc-"));
});
afterEach(async () => {
	for (const pid of spawned.splice(0)) {
		try {
			process.kill(pid, "SIGKILL");
		} catch {}
	}
	await rm(home, { recursive: true, force: true });
});

function holder(...flags: string[]) {
	const child = Bun.spawn([process.execPath, FIXTURE, home, "gateway", ...flags], {
		stdout: "pipe",
		stderr: "inherit",
	});
	spawned.push(child.pid);
	return child;
}

async function readLines(stream: ReadableStream<Uint8Array>, count: number): Promise<string[]> {
	const lines: string[] = [];
	const decoder = new TextDecoder();
	let buffer = "";
	for await (const chunk of stream) {
		buffer += decoder.decode(chunk);
		const parts = buffer.split("\n");
		buffer = parts.pop() ?? "";
		lines.push(...parts);
		if (lines.length >= count) break;
	}
	return lines;
}

test("20 concurrent contenders produce exactly one holder", async () => {
	const contenders = Array.from({ length: 20 }, () => holder());
	const firstLines = await Promise.all(contenders.map(async (c) => (await readLines(c.stdout, 1))[0]));
	expect(firstLines.filter((line) => line === "held")).toHaveLength(1);
	expect(firstLines.filter((line) => line === "lease_held")).toHaveLength(19);
}, 30_000);

test("SIGKILL of the holder releases the lease", async () => {
	const child = holder();
	expect(await readLines(child.stdout, 1)).toEqual(["held"]);
	expect(await leaseHeld(home, "gateway")).toBe(true);
	child.kill("SIGKILL");
	await child.exited;
	const lease = await acquireLease(home, "gateway");
	await lease.release();
});

// Outcome check. Bun's spawn also closes non-standard descriptors in children,
// so FD_CLOEXEC itself is enforced by acquireLease's fcntl(F_GETFD) check,
// which refuses any lease descriptor that lacks it.
async function runGuardFixture(path: string, action: string): Promise<void> {
	const child = Bun.spawn([process.execPath, PATH_GUARD_FIXTURE, path, action], {
		stdout: "pipe",
		stderr: "inherit",
	});
	spawned.push(child.pid);
	await new Response(child.stdout).text();
	await child.exited;
}

test("SIGKILL of a path guard holder leaves a stale path the next guard recovers", async () => {
	const path = join(home, "HEAD.lock");
	const child = Bun.spawn([process.execPath, PATH_GUARD_FIXTURE, path], {
		stdout: "pipe",
		stderr: "inherit",
	});
	spawned.push(child.pid);
	expect(await readLines(child.stdout, 1)).toEqual(["held"]);
	child.kill("SIGKILL");
	await child.exited;
	expect(existsSync(path)).toBe(true);
	const guard = await acquirePathGuard(path);
	expect(guard).toBeDefined();
	await guard?.release();
	expect(existsSync(path)).toBe(false);
});

test("interruption before guard publication never exposes a partial native lock path", async () => {
	const directory = join(home, "git");
	const path = join(directory, "HEAD.lock");
	await runGuardFixture(path, "acquire:publication-before-rename");
	expect(existsSync(path)).toBe(false);
	const entries = await readdir(directory);
	expect(entries.some((name) => name.startsWith(".HEAD.lock.gajae-guard-"))).toBe(true);
	const guard = await acquirePathGuard(path);
	expect(guard).toBeDefined();
	// Acquisition reclaims the owned stale staging sibling before publishing its own.
	expect(await readdir(directory)).toEqual(["HEAD.lock"]);
	await guard?.release();
	expect(existsSync(path)).toBe(false);
});

test("path guard acquisition preserves active staging directories and foreign files", async () => {
	const directory = join(home, "git");
	const path = join(directory, "HEAD.lock");
	await mkdir(directory, { recursive: true });
	const foreignDir = join(directory, ".HEAD.lock.gajae-guard-foreign");
	await mkdir(foreignDir);
	await writeFile(join(foreignDir, "foreign.txt"), "keep\n");
	const mixedDir = join(directory, ".HEAD.lock.gajae-guard-mixed");
	await mkdir(mixedDir);
	await writeFile(join(mixedDir, ".gajae-path-guard"), "gajae-way-path-guard\n");
	await writeFile(join(mixedDir, "keep.txt"), "keep\n");
	const foreignFile = join(directory, ".HEAD.lock.gajae-guard-file");
	await writeFile(foreignFile, "not a directory\n");
	let entered!: () => void;
	let unblock!: () => void;
	const hookEntered = new Promise<void>((resolve) => {
		entered = resolve;
	});
	const hookRelease = new Promise<void>((resolve) => {
		unblock = resolve;
	});
	let activeStaging: string | undefined;
	const active = acquirePathGuard(path, async (phase) => {
		if (phase !== "publication-before-rename") return;
		const entries = await readdir(directory);
		activeStaging = entries.find(
			(name) =>
				name.startsWith(".HEAD.lock.gajae-guard-") &&
				name !== ".HEAD.lock.gajae-guard-foreign" &&
				name !== ".HEAD.lock.gajae-guard-mixed" &&
				name !== ".HEAD.lock.gajae-guard-file",
		);
		entered();
		await hookRelease;
	});
	await hookEntered;
	expect(activeStaging).toBeDefined();
	if (activeStaging === undefined) throw new Error("active staging directory was not observed");
	const second = await acquirePathGuard(path);
	expect(second).toBeDefined();
	expect(await readdir(directory)).toContain(activeStaging);
	expect(await readFile(join(foreignDir, "foreign.txt"), "utf8")).toBe("keep\n");
	expect(await readFile(join(mixedDir, ".gajae-path-guard"), "utf8")).toBe("gajae-way-path-guard\n");
	expect(await readFile(join(mixedDir, "keep.txt"), "utf8")).toBe("keep\n");
	expect(await readFile(foreignFile, "utf8")).toBe("not a directory\n");
	unblock();
	expect(await active).toBeUndefined();
	expect(existsSync(join(directory, activeStaging))).toBe(false);
	await second?.release();
	expect(existsSync(path)).toBe(false);
	expect(existsSync(join(foreignDir, "foreign.txt"))).toBe(true);
	expect(existsSync(join(mixedDir, "keep.txt"))).toBe(true);
	expect(existsSync(foreignFile)).toBe(true);
});

test("interruption after guard publication leaves a recoverable complete marker", async () => {
	const path = join(home, "git", "HEAD.lock");
	await runGuardFixture(path, "acquire:publication-after-rename");
	expect(existsSync(path)).toBe(true);
	expect(await readFile(join(path, ".gajae-path-guard"), "utf8")).toBe("gajae-way-path-guard\n");
	const guard = await acquirePathGuard(path);
	expect(guard).toBeDefined();
	await guard?.release();
	expect(existsSync(path)).toBe(false);
});

test("interruption before guard release rename leaves the complete pathname recoverable", async () => {
	const path = join(home, "git", "HEAD.lock");
	await runGuardFixture(path, "release:release-before-rename");
	expect(existsSync(path)).toBe(true);
	expect(await readFile(join(path, ".gajae-path-guard"), "utf8")).toBe("gajae-way-path-guard\n");
	const guard = await acquirePathGuard(path);
	expect(guard).toBeDefined();
	await guard?.release();
	expect(existsSync(path)).toBe(false);
});

test("interruption after guard release rename frees the native pathname", async () => {
	const directory = join(home, "git");
	const path = join(directory, "HEAD.lock");
	await runGuardFixture(path, "release:release-after-rename");
	expect(existsSync(path)).toBe(false);
	const entries = await readdir(directory);
	expect(entries.some((name) => name.startsWith(".HEAD.lock.gajae-guard-released-"))).toBe(true);
	const guard = await acquirePathGuard(path);
	expect(guard).toBeDefined();
	await guard?.release();
	expect(existsSync(path)).toBe(false);
});

test("a surviving child does not keep the lease after the holder dies (FD_CLOEXEC)", async () => {
	const child = holder("--child");
	const lines = await readLines(child.stdout, 2);
	const grandchild = Number(lines.find((line) => line.startsWith("child "))?.slice("child ".length));
	expect(Number.isSafeInteger(grandchild)).toBe(true);
	spawned.push(grandchild);
	child.kill("SIGKILL");
	await child.exited;
	expect(() => process.kill(grandchild, 0)).not.toThrow();
	const lease = await acquireLease(home, "gateway");
	await lease.release();
});
