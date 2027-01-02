import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, readFile, realpath, rm, rmdir, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CliRunner } from "@gajae-gateway/subsession";
import {
	parseSessionCgroupRecord,
	SESSION_CGROUP_DIR_ENV,
	SessionCgroupManager,
	sessionCgroupIdentity,
	sessionCgroupMetaKey,
	sessionContainmentStatus,
} from "../src/orchestrator/session-cgroup";
import { BrokerSessionPort, WORK_LANE_SCOPE_ENV, workLaneScopeToken } from "../src/orchestrator/session-port";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { noRelay } from "./session-port.fake";

function shellQuote(value: string): string {
	return `'${value.replaceAll("'", "'\\''")}'`;
}

async function probeDelegatedCgroup(): Promise<SessionCgroupManager | undefined> {
	const manager = await SessionCgroupManager.discover();
	if (manager === undefined) return undefined;
	const probe = join(manager.basePath, `gajaeway-probe-${process.pid}-${randomUUID()}`);
	try {
		await mkdir(probe, { mode: 0o700 });
		await readFile(join(probe, "cgroup.events"), "utf8");
		await writeFile(join(probe, "cgroup.kill"), "1\n", "utf8");
		await rmdir(probe);
		return manager;
	} catch {
		await rmdir(probe).catch(() => undefined);
		return undefined;
	}
}

const cgroups = await probeDelegatedCgroup();
const cgroupTest = test.skipIf(cgroups === undefined);

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 5_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await condition()) return;
		await Bun.sleep(25);
	}
	throw new Error("condition did not become true");
}

function processAlive(pid: number): boolean {
	try {
		const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
		const close = stat.lastIndexOf(")");
		if (close >= 0 && stat.slice(close + 2).startsWith("Z")) return false;
	} catch {
		return false;
	}
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

async function killAndWait(pid: number): Promise<void> {
	if (!processAlive(pid)) return;
	try {
		process.kill(pid, "SIGKILL");
	} catch {
		return;
	}
	await waitFor(() => !processAlive(pid)).catch(() => undefined);
}

async function removeCgroup(manager: SessionCgroupManager, path: string | undefined): Promise<void> {
	if (path === undefined) return;
	await rmdir(path).catch(() => undefined);
	if (existsSync(path)) {
		await writeFile(join(path, "cgroup.kill"), "1\n").catch(() => undefined);
		await Bun.sleep(25);
		await rmdir(path).catch(() => undefined);
	}
}

test("persisted session cgroup records fail closed when malformed", () => {
	expect(parseSessionCgroupRecord(undefined)).toBeUndefined();
	expect(parseSessionCgroupRecord("not json")).toBeUndefined();
	expect(parseSessionCgroupRecord(JSON.stringify({ version: 1, path: "/tmp/x", dev: 1, ino: 2 }))).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "retrospective",
				path: "/tmp/x",
				dev: 1,
				ino: 2,
				workerUid: 1,
				workerGids: [],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "launch",
				path: "relative",
				dev: 1,
				ino: 2,
				workerUid: 1,
				workerGids: [],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "launch",
				path: "/tmp/x",
				dev: -1,
				ino: 2,
				workerUid: 1,
				workerGids: [],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 2,
				provenance: "launch",
				path: "/tmp/x",
				dev: 1,
				ino: 2,
				workerUid: 1,
				workerGids: [],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "launch",
				path: "/tmp/x",
				dev: 1,
				ino: 2,
				workerUid: -1,
				workerGids: [],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "launch",
				path: "/tmp/x",
				dev: 1,
				ino: 2,
				workerUid: 1,
				workerGids: ["x"],
			}),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({
				version: 3,
				provenance: "launch",
				path: "/tmp/x",
				dev: 1,
				ino: 2,
				workerUid: 1000,
				workerGids: [4, 1000],
			}),
		),
	).toEqual({
		version: 3,
		provenance: "launch",
		path: "/tmp/x",
		dev: 1,
		ino: 2,
		workerUid: 1000,
		workerGids: [4, 1000],
	});
});

cgroupTest("a session cgroup migrates existing descendants and kills detached descendants emptied", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-cgroup-"));
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	const ready = join(directory, "ready");
	const trigger = join(directory, "trigger");
	const detachedFile = join(directory, "detached.pid");
	const scopeToken = randomUUID();
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let scoped: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	try {
		const script = [
			"set -e",
			`while :; do`,
			`  if [ -f ${shellQuote(trigger)} ] && [ ! -f ${shellQuote(ready)} ]; then`,
			`    ( setsid sh -c ${shellQuote(`cd /; echo $$ > ${shellQuote(detachedFile)}; exec env -i ${shellQuote(sleep)} 300`)} </dev/null >/dev/null 2>&1 & )`,
			`    : > ${shellQuote(ready)}`,
			"  fi",
			"  sleep 0.05",
			"done",
		].join("\n");
		host = Bun.spawn(["sh", "-c", script, "sdk session-host-internal"], {
			stdout: "ignore",
			stderr: "ignore",
		});
		scoped = Bun.spawn([sleep, "300"], {
			env: { ...process.env, [WORK_LANE_SCOPE_ENV]: scopeToken },
			stdout: "ignore",
			stderr: "ignore",
		});
		await waitFor(() => processAlive(host!.pid) && processAlive(scoped!.pid));
		const record = await manager.contain({
			identity: sessionCgroupIdentity(directory, "migrate-existing"),
			hostPid: host.pid,
			scope: { envName: WORK_LANE_SCOPE_ENV, envValue: scopeToken },
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		expect(recordPath).toBeDefined();
		expect(await manager.isMember(record!, host.pid)).toBe(true);
		expect(await manager.isMember(record!, scoped.pid)).toBe(true);

		await writeFile(trigger, "go\n");
		await waitFor(() => existsSync(ready) && existsSync(detachedFile));
		let detachedPid = 0;
		await waitFor(async () => {
			const raw = await readFile(detachedFile, "utf8").catch(() => "");
			detachedPid = Number(raw.trim());
			return Number.isSafeInteger(detachedPid) && detachedPid > 1;
		});
		await waitFor(() => processAlive(detachedPid));
		expect(await manager.isMember(record!, detachedPid)).toBe(true);

		// The delegated cgroup is owned by the same UID as the test worker, so
		// migration to a sibling cgroup is possible and proof fails closed.
		expect(await manager.terminateAndVerify(record!)).toBe(false);
		expect(processAlive(host.pid)).toBe(true);

		// A distinct, non-owner worker identity cannot write the delegated cgroupfs;
		// termination under that provable boundary empties the cgroup subtree.
		const isolatedRecord = { ...record!, workerUid: 65_534, workerGids: [] as const };
		expect(await manager.terminateAndVerify(isolatedRecord)).toBe(true);
		expect(processAlive(host.pid)).toBe(false);
		expect(processAlive(scoped.pid)).toBe(false);
		expect(processAlive(detachedPid)).toBe(false);
		expect(await manager.verify(record!)).toBe(true);
		expect(await manager.isMember(record!, host.pid)).toBe(false);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (scoped !== undefined) await killAndWait(scoped.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("containment refuses unavailable boundaries and malformed records", async () => {
	const manager = cgroups!;
	const record = await manager.contain({
		identity: sessionCgroupIdentity("missing-boundary", randomUUID()),
		hostPid: 2_147_000_000,
	});
	expect(record).toBeUndefined();
	const bogus = {
		version: 3 as const,
		provenance: "launch" as const,
		path: join(manager.basePath, "does-not-exist"),
		dev: 0,
		ino: 0,
		workerUid: 65_534,
		workerGids: [] as const,
	};
	expect(await manager.verify(bogus)).toBe(false);
	expect(await manager.terminateAndVerify(bogus)).toBe(false);
});

cgroupTest(
	"BrokerSessionPort binds work-lane hosts into a cgroup and refuses same-UID containment proof across restart",
	async () => {
		const manager = cgroups!;
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-bind-"));
		const home = join(directory, "home");
		const repo = join(directory, "repo");
		await mkdir(home, { recursive: true });
		await mkdir(repo, { recursive: true });
		const sleep = Bun.which("sleep") ?? "/bin/sleep";
		let host: ReturnType<typeof Bun.spawn> | undefined;
		let recordPath: string | undefined;
		const database = await Store.open(join(directory, "gateway.sqlite"));
		const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
		database.transaction((tx) =>
			database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
		);
		try {
			const loop = "while :; do sleep 1; done";
			host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
			await waitFor(() => processAlive(host!.pid));
			const sessionId = "s-bind";
			const run: CliRunner = async (args) => {
				if (args.includes("session.create")) {
					return {
						exitCode: 0,
						stdout: JSON.stringify({ ok: true, result: { sessionId } }),
						stderr: "",
					};
				}
				if (args.includes("inspect")) {
					return {
						exitCode: 0,
						stdout: JSON.stringify({
							ok: true,
							result: {
								session: {
									sessionId,
									live: true,
									deleted: false,
									pid: host!.pid,
									locator: { cwd: repo },
								},
							},
						}),
						stderr: "",
					};
				}
				throw new Error(`unexpected command ${args.join(" ")}`);
			};
			const port = new BrokerSessionPort({
				database,
				authority,
				gatewayHome: home,
				cli: run,
				tailRunner: new TailRunner({ stream: noRelay, repo }),
				sleep: async () => {},
				sessionCgroups: manager,
			});
			const binding = await port.bind({ originKey: "work/task/bind-lane", epoch: 0, repo });
			expect(binding.sessionId).toBe(sessionId);
			const metaKey = sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId);
			const record = parseSessionCgroupRecord(database.core.metaGet(metaKey));
			expect(record).toBeDefined();
			expect(record?.provenance).toBe("launch");
			expect(record?.workerUid).toBe(process.getuid?.());
			expect(record?.workerGids).toContain(process.getgid?.());
			recordPath = record?.path;
			expect(await manager.isMember(record!, host.pid)).toBe(true);

			// A fresh port instance over the same durable record sees that the
			// delegated cgroup is same-UID writable, so it refuses containment proof
			// and leaves the host alive instead of treating cgroup emptiness as proof.
			const restarted = new BrokerSessionPort({
				database,
				authority,
				gatewayHome: home,
				cli: run,
				tailRunner: new TailRunner({ stream: noRelay, repo }),
				sleep: async () => {},
				sessionCgroups: manager,
			});
			expect(await restarted.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
			expect(processAlive(host.pid)).toBe(true);
			expect(await manager.isMember(record!, host.pid)).toBe(true);
		} finally {
			if (host !== undefined) await killAndWait(host.pid);
			if (recordPath !== undefined) await removeCgroup(manager, recordPath);
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	},
);

cgroupTest("reusing a live work host without launch provenance does not persist containment proof", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-retrospective-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	let host: ReturnType<typeof Bun.spawn> | undefined;
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid));
		const sessionId = "s-retrospective";
		const originKey = "work/task/retrospective-lane";
		const owned = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey,
				epoch: 0,
				repo,
			}),
		);
		expect(owned).toBe(true);
		database.core.metaSet(`session_principal_delivered:${originKey}`, `0:${sessionId}`);
		const run: CliRunner = async (args) => {
			if (!args.includes("inspect")) throw new Error(`unexpected command ${args.join(" ")}`);
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					ok: true,
					result: {
						session: { sessionId, live: true, deleted: false, pid: host!.pid, locator: { cwd: repo } },
					},
				}),
				stderr: "",
			};
		};
		const port = new BrokerSessionPort({
			database,
			authority,
			gatewayHome: home,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		await expect(port.bind({ originKey, epoch: 0, repo })).resolves.toMatchObject({ sessionId });
		const metaKey = sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId);
		expect(parseSessionCgroupRecord(database.core.metaGet(metaKey))).toBeUndefined();
		expect(await port.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
		expect(processAlive(host!.pid)).toBe(true);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("a proven empty session boundary can be retired while a populated one is retained", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-release-"));
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	try {
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid));
		const record = await manager.contain({
			identity: sessionCgroupIdentity(directory, "release-empty"),
			hostPid: host.pid,
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		// A populated boundary is crash-recovery evidence, never cleanup.
		expect(await manager.release(record!)).toBe(false);
		expect(existsSync(record!.path)).toBe(true);
		await killAndWait(host.pid);
		await waitFor(async () => await manager.release(record!));
		expect(existsSync(record!.path)).toBe(false);
		// Already retired: the durable record no longer names a live boundary.
		expect(await manager.release(record!)).toBe(false);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("releasing a reclaimed session removes the boundary and its durable record", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-release-record-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	try {
		const sessionId = "release-record";
		const metaKey = sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId);
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid));
		const record = await manager.contain({
			identity: sessionCgroupIdentity(authority.canonicalAgentDir, sessionId),
			hostPid: host.pid,
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		database.core.metaSet(metaKey, JSON.stringify(record));
		const port = new BrokerSessionPort({
			database,
			authority,
			cli: async () => {
				throw new Error("unexpected command");
			},
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		// A live boundary keeps both the directory and the evidence.
		await port.releaseSessionContainment({ sessionIds: [sessionId] });
		expect(database.core.metaGet(metaKey)).toBeDefined();
		expect(existsSync(record!.path)).toBe(true);
		await killAndWait(host.pid);
		await waitFor(async () => {
			await port.releaseSessionContainment({ sessionIds: [sessionId] });
			return database.core.metaGet(metaKey) === undefined;
		});
		expect(existsSync(record!.path)).toBe(false);
		await port.releaseSessionContainment({ sessionIds: [sessionId] });
		expect(database.core.metaGet(metaKey)).toBeUndefined();
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("containment proof refuses a live host outside its persisted cgroup without killing it", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-outside-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	let contained: ReturnType<typeof Bun.spawn> | undefined;
	let outside: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const loop = "while :; do sleep 1; done";
		contained = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		outside = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(contained!.pid) && processAlive(outside!.pid));
		const sessionId = "s-outside";
		const originKey = "work/task/outside-lane";
		const record = await manager.contain({
			identity: sessionCgroupIdentity(authority.canonicalAgentDir, sessionId),
			hostPid: contained.pid,
			scope: {
				envName: WORK_LANE_SCOPE_ENV,
				envValue: workLaneScopeToken(authority.canonicalAgentDir, originKey),
			},
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		database.core.metaSet(sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId), JSON.stringify(record));
		const owned = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey,
				epoch: 0,
				repo,
			}),
		);
		expect(owned).toBe(true);
		const run: CliRunner = async (args) => {
			if (!args.includes("inspect")) throw new Error(`unexpected command ${args.join(" ")}`);
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					ok: true,
					result: {
						session: { sessionId, live: true, deleted: false, pid: outside!.pid, locator: { cwd: repo } },
					},
				}),
				stderr: "",
			};
		};
		const port = new BrokerSessionPort({
			database,
			authority,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		expect(await port.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
		expect(processAlive(outside!.pid)).toBe(true);
		expect(await manager.isMember(record!, contained.pid)).toBe(true);
	} finally {
		if (contained !== undefined) await killAndWait(contained.pid);
		if (outside !== undefined) await killAndWait(outside.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("containment proof refuses a delegated boundary with an escaped sibling-cgroup writer", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-sibling-"));
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let escaped: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	let siblingPath: string | undefined;
	try {
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		escaped = Bun.spawn([sleep, "300"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid) && processAlive(escaped!.pid));
		const record = await manager.contain({
			identity: sessionCgroupIdentity(directory, "sibling-escape"),
			hostPid: host.pid,
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		expect(await manager.isMember(record!, host.pid)).toBe(true);
		// A same-UID descendant can create a sibling cgroup under the gateway's
		// delegated subtree and migrate itself out of the session boundary.
		siblingPath = join(manager.basePath, `gajaeway-session-escape-${process.pid}-${randomUUID()}`);
		await mkdir(siblingPath, { mode: 0o700 });
		await writeFile(join(siblingPath, "cgroup.procs"), `${escaped.pid}\n`, "utf8");
		expect(await manager.isMember(record!, escaped.pid)).toBe(false);

		expect(await manager.terminateAndVerify(record!)).toBe(false);
		expect(processAlive(escaped.pid)).toBe(true);
		expect(processAlive(host.pid)).toBe(true);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (escaped !== undefined) await killAndWait(escaped.pid);
		if (siblingPath !== undefined) await removeCgroup(manager, siblingPath);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		await rm(directory, { recursive: true, force: true });
	}
});

test("containment discovery fails closed on the documented macOS path", async () => {
	// cgroup v2 is Linux-only. The default macOS LaunchAgent host must report the
	// boundary as unavailable so lane reclamation retains worktrees instead of
	// treating a point-in-time process scan as containment proof.
	expect(await SessionCgroupManager.discover({ platform: "darwin" })).toBeUndefined();
	expect(sessionContainmentStatus(undefined, "darwin")).toEqual({
		available: false,
		provider: "none",
		platform: "darwin",
		reason: "platform_without_cgroup",
	});
});

test("containment capability names an unavailable Linux cgroup delegation", () => {
	expect(sessionContainmentStatus(undefined, "linux")).toEqual({
		available: false,
		provider: "none",
		platform: "linux",
		reason: "cgroup_v2_unavailable",
	});
});

test("containment discovery rejects a delegated directory that cannot support session cgroups", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-discover-"));
	const delegation = join(directory, "delegated");
	await mkdir(delegation);
	try {
		expect(
			await SessionCgroupManager.discover({
				mountPoint: directory,
				relativePath: "/delegated",
				procRoot: join(directory, "proc"),
			}),
		).toBeUndefined();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("containment discovery keeps lane hosts outside the gateway unit kill boundary", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-session-boundary-"));
	const mountPoint = join(root, "cgroup");
	const procSelf = join(root, "proc", "self");
	const sliceDir = join(mountPoint, "user.slice", "user-1000.slice", "user@1000.service", "app.slice");
	const gatewayUnit = join(sliceDir, "gajaeway-gateway.service");
	const gatewayChild = join(gatewayUnit, "nested");
	const brokerUnit = join(sliceDir, "gajaeway-broker.service");
	const externalSlice = join(mountPoint, "gajaeway-sessions.slice");
	const symlinkIntoGateway = join(mountPoint, "escape-link");
	await mkdir(procSelf, { recursive: true });
	await mkdir(gatewayChild, { recursive: true });
	await mkdir(externalSlice, { recursive: true });
	await symlink(gatewayUnit, symlinkIntoGateway);
	const realMount = await realpath(mountPoint);
	await writeFile(
		join(procSelf, "cgroup"),
		"0::/user.slice/user-1000.slice/user@1000.service/app.slice/gajaeway-gateway.service\n",
		"utf8",
	);
	await writeFile(join(procSelf, "mountinfo"), `42 1 0:30 / ${realMount} rw - cgroup2 cgroup2 rw\n`, "utf8");

	const usable = async () => true;
	try {
		// Without a sibling broker unit or explicit external directory, discovery fails closed
		// instead of placing active lane hosts inside gajaeway-gateway.service.
		expect(
			await SessionCgroupManager.discover({
				platform: "linux",
				procRoot: join(root, "proc"),
				env: {},
				probeDelegation: usable,
			}),
		).toBeUndefined();

		// Explicit GAJAEWAY_SESSION_CGROUP_DIR pointing to the gateway unit, its child,
		// or a symlink to it is rejected fail-closed.
		for (const badPath of [gatewayUnit, gatewayChild, symlinkIntoGateway]) {
			expect(
				await SessionCgroupManager.discover({
					platform: "linux",
					procRoot: join(root, "proc"),
					env: { [SESSION_CGROUP_DIR_ENV]: badPath },
					probeDelegation: usable,
				}),
			).toBeUndefined();
		}

		// Explicit GAJAEWAY_SESSION_CGROUP_DIR strictly outside the gateway unit is accepted.
		const external = await SessionCgroupManager.discover({
			platform: "linux",
			procRoot: join(root, "proc"),
			env: { [SESSION_CGROUP_DIR_ENV]: externalSlice },
			probeDelegation: usable,
		});
		expect(external).toBeDefined();
		expect(external?.basePath).toBe(await realpath(externalSlice));

		// With the sibling gajaeway-broker.service cgroup present, default systemd discovery
		// selects the broker unit rather than gajaeway-gateway.service.
		await mkdir(brokerUnit, { recursive: true });
		const siblingBroker = await SessionCgroupManager.discover({
			platform: "linux",
			procRoot: join(root, "proc"),
			env: {},
			probeDelegation: usable,
		});
		expect(siblingBroker).toBeDefined();
		expect(siblingBroker?.basePath).toBe(await realpath(brokerUnit));

		// Non-gateway service units never fall back to their own cgroup without an explicit external base.
		const customUnit = join(sliceDir, "custom-gateway.service");
		await mkdir(customUnit, { recursive: true });
		await writeFile(
			join(procSelf, "cgroup"),
			"0::/user.slice/user-1000.slice/user@1000.service/app.slice/custom-gateway.service\n",
			"utf8",
		);
		expect(
			await SessionCgroupManager.discover({
				platform: "linux",
				procRoot: join(root, "proc"),
				env: {},
				probeDelegation: usable,
			}),
		).toBeUndefined();
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("BrokerSessionPort reports unavailable containment and refuses proof on macOS", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-darwin-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const port = new BrokerSessionPort({
			database,
			authority,
			gatewayHome: home,
			cli: async () => {
				throw new Error("no broker command is expected");
			},
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			platform: "darwin",
		});
		expect(await port.sessionContainmentStatus()).toEqual({
			available: false,
			provider: "none",
			platform: "darwin",
			reason: "platform_without_cgroup",
		});
		const sessionId = "s-darwin";
		database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				sessionId,
				originKey: "work/task/darwin-lane",
				epoch: 0,
				repo,
				authority,
			}),
		);
		// No durable boundary exists to terminate and verify, so the proof stays false.
		expect(await port.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
	} finally {
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
