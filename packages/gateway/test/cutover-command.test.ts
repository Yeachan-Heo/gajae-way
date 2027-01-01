import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { lstat, mkdir, mkdtemp, readdir, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import { loadConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { runCutover } from "../src/ops/cutover";
import type { CliProcessControl, CliProducerInspection } from "../src/orchestrator/cli-session-port";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";
import { StoreCore } from "../src/store/core";

const homes: string[] = [];

afterEach(async () => {
	await Promise.all(homes.splice(0).map((home) => rm(home, { recursive: true, force: true })));
});

async function fixture() {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-"));
	homes.push(root);
	const home = join(root, "home");
	const oldAgent = join(root, "old-agent");
	const targetAgent = join(root, "target-agent");
	await Promise.all([mkdir(home), mkdir(oldAgent), mkdir(targetAgent)]);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, gjc: { agentDir: await realpath(targetAgent) } }),
	);
	const config = await loadConfig({ home });
	const layout = homeLayout(home);
	const database = await Store.open(layout.db, { canonicalAgentDir: await realpath(oldAgent) });
	database.transaction((tx) =>
		database.inbox.enqueue(tx, {
			messageId: "open-before-cutover",
			originKey: "discord:channel:cutover",
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "cutover" }),
			body: "pending inbound",
		}),
	);
	database.close();
	return { root, home, oldAgent, targetAgent, config, layout };
}

async function readSnapshot(path: string): Promise<Buffer> {
	return readFile(path);
}

test("cutover backs up, exports open work, then quarantines under one lease", async () => {
	const f = await fixture();
	const code = await runCutover({ config: f.config, agentDir: f.targetAgent });
	expect(code).toBe(0);
	const backups = await readdir(f.layout.backupsDir);
	const backupName = backups.find((name) => /^pre-cutover-.*\.db$/.test(name));
	expect(backupName).toBeDefined();
	const backup = join(f.layout.backupsDir, backupName as string);
	const exportPath = backup.slice(0, -3) + ".open-work.json";
	expect((await lstat(backup)).mode & 0o777).toBe(0o600);
	expect((await lstat(exportPath)).mode & 0o777).toBe(0o600);
	expect(await Bun.file(`${backup}-wal`).exists()).toBe(false);
	const backupDb = await Store.openReadonly(backup);
	try {
		expect(backupDb.core.quickCheckDetail()).toBe("ok");
		expect(backupDb.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
	} finally {
		backupDb.close();
	}
	const exported = JSON.parse(await readFile(exportPath, "utf8"));
	expect(exported).toMatchObject({
		kind: "gajaeway.open-work-export",
		version: 1,
		reason: "cutover",
		counts: { inbound: 1 },
	});
	expect(exported.inbound.map((row: { messageId: string }) => row.messageId)).toEqual(["open-before-cutover"]);
	const database = await Store.openReadonly(f.layout.db);
	try {
		expect(database.bindings.authority).toEqual({
			canonicalAgentDir: await realpath(f.targetAgent),
			identity: `gjc:${await realpath(f.targetAgent)}`,
		});
		expect(database.inspectBrokerAuthority().openInbound).toBe(0);
		expect(database.bindings.isQuarantined("inbound", "open-before-cutover")).toBe(true);
	} finally {
		database.close();
	}
	const second = await runCutover({ config: f.config, agentDir: f.targetAgent });
	expect(second).toBe(1);
});

test("cutover refuses config/argument mismatch and held gateway lease before backup", async () => {
	const f = await fixture();
	const before = await readSnapshot(f.layout.db);
	expect(await runCutover({ config: f.config, agentDir: f.oldAgent })).toBe(1);
	expect(await readSnapshot(f.layout.db)).toEqual(before);
	const lease = await acquireLease(f.home, "gateway");
	try {
		expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(1);
	} finally {
		await lease.release();
	}
	expect(await readSnapshot(f.layout.db)).toEqual(before);
	expect(await Bun.file(f.layout.backupsDir).exists()).toBe(false);
});

test("export failure leaves the live database bytes and authority unchanged", async () => {
	const f = await fixture();
	const before = await readSnapshot(f.layout.db);
	const collect = StoreCore.prototype.collectOpenWork;
	StoreCore.prototype.collectOpenWork = () => {
		throw new Error("injected export failure");
	};
	try {
		expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(1);
	} finally {
		StoreCore.prototype.collectOpenWork = collect;
	}
	expect(await readSnapshot(f.layout.db)).toEqual(before);
	const check = await Store.openReadonly(f.layout.db);
	try {
		expect(check.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
	} finally {
		check.close();
	}
});

test("a corrupt record is exported as invalid before settlement refuses it", async () => {
	const f = await fixture();
	const raw = new Database(f.layout.db);
	raw
		.query(
			"INSERT INTO lane_jobs(job_id, lane_key, branch, worktree_path, state, record_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		)
		.run(
			"lanejob-cutover-invalid",
			"invalid-lane",
			"main",
			f.home,
			"running",
			"{broken",
			new Date().toISOString(),
			new Date().toISOString(),
		);
	raw.close();
	const beforeDatabase = await Store.openReadonly(f.layout.db);
	const beforeAuthority = beforeDatabase.bindings.authority;
	beforeDatabase.close();
	expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(1);
	const files = await readdir(f.layout.backupsDir);
	const exportName = files.find((name) => name.endsWith(".open-work.json"));
	expect(exportName).toBeDefined();
	const exported = JSON.parse(await readFile(join(f.layout.backupsDir, exportName as string), "utf8"));
	expect(exported.work.invalid).toHaveLength(1);
	expect(exported.work.invalid[0]).toMatchObject({ jobId: "lanejob-cutover-invalid", recordJson: "{broken" });
	const check = await Store.openReadonly(f.layout.db);
	try {
		expect(check.bindings.authority).toEqual(beforeAuthority);
		expect(check.bindings.isQuarantined("work", "lanejob-cutover-invalid")).toBe(false);
	} finally {
		check.close();
	}
});

test("agy cutover accepts a symlinked configured stateDir by comparing canonical paths", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-agy-"));
	homes.push(root);
	const home = join(root, "home");
	const oldState = join(root, "old-state");
	const targetState = join(root, "target-state");
	const linkedState = join(root, "linked-state");
	await Promise.all([mkdir(home), mkdir(oldState), mkdir(targetState)]);
	await symlink(targetState, linkedState);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { stateDir: linkedState } }),
	);
	const config = await loadConfig({ home });
	const layout = homeLayout(home);
	const database = await Store.open(layout.db, { canonicalAgentDir: await realpath(oldState) });
	database.close();
	const log = console.log;
	const error = console.error;
	console.log = () => {};
	console.error = () => {};
	try {
		expect(await runCutover({ config, agentDir: targetState })).toBe(0);
	} finally {
		console.log = log;
		console.error = error;
	}
	const current = await Store.openReadonly(layout.db);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: await realpath(targetState),
			identity: `agy:${await realpath(targetState)}`,
		});
	} finally {
		current.close();
	}
});

test("agy cutover creates a fresh configured state directory before canonicalizing", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-agy-fresh-"));
	homes.push(root);
	const home = join(root, "home");
	const oldState = join(root, "old-state");
	const targetState = join(root, "broker", "agy");
	await Promise.all([mkdir(home), mkdir(oldState)]);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { stateDir: targetState } }),
	);
	const config = await loadConfig({ home });
	const layout = homeLayout(home);
	const database = await Store.open(layout.db, { canonicalAgentDir: await realpath(oldState) });
	database.close();
	const log = console.log;
	const error = console.error;
	console.log = () => {};
	console.error = () => {};
	try {
		expect(await runCutover({ config, agentDir: targetState })).toBe(0);
	} finally {
		console.log = log;
		console.error = error;
	}
	expect((await lstat(targetState)).isDirectory()).toBe(true);
	const current = await Store.openReadonly(layout.db);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: await realpath(targetState),
			identity: `agy:${await realpath(targetState)}`,
		});
	} finally {
		current.close();
	}
});

test("agy cutover updates the configured non-default dbPath instead of the home-default database", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-agy-dbpath-"));
	homes.push(root);
	const home = join(root, "home");
	const oldState = join(root, "old-state");
	const targetState = join(root, "target-state");
	const customDbPath = join(root, "state", "custom-gateway.db");
	await Promise.all([mkdir(home), mkdir(oldState), mkdir(targetState), mkdir(join(root, "state"))]);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, engine: "agy", dbPath: customDbPath, agy: { stateDir: targetState } }),
	);
	const config = await loadConfig({ home });
	expect(config.dbPath).toBe(customDbPath);
	const layout = homeLayout(home);
	const database = await Store.open(customDbPath, { canonicalAgentDir: await realpath(oldState) });
	database.close();
	const log = console.log;
	const error = console.error;
	console.log = () => {};
	console.error = () => {};
	try {
		expect(await runCutover({ config, agentDir: targetState })).toBe(0);
	} finally {
		console.log = log;
		console.error = error;
	}
	expect(await Bun.file(layout.db).exists()).toBe(false);
	const current = await Store.openReadonly(customDbPath);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: await realpath(targetState),
			identity: `agy:${await realpath(targetState)}`,
		});
	} finally {
		current.close();
	}
});

test("CLI cutover clears bare overrides from the previous engine and preserves portable ones", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-cli-model-"));
	homes.push(root);
	const home = join(root, "home");
	const oldState = join(root, "old-state");
	const targetState = join(root, "target-state");
	await Promise.all([mkdir(home), mkdir(oldState), mkdir(targetState)]);
	const layout = homeLayout(home);
	await mkdir(layout.brokerAgentDir, { recursive: true });
	await writeFile(
		join(layout.brokerAgentDir, "models.yml"),
		["profiles:", "  sol-balanced:", "    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }"].join("\n"),
	);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({
			schemaVersion: 1,
			engine: "codex",
			model: "openai-codex/gpt-6-astra:high",
			codex: { stateDir: targetState },
		}),
	);
	const config = await loadConfig({ home });
	const oldCanonical = await realpath(oldState);
	const database = await Store.open(layout.db, {
		authority: { canonicalAgentDir: oldCanonical, identity: `agy:${oldCanonical}` },
	});
	const registry = new MonitorRegistry(database, { engine: "codex", agentDir: config.gjc.agentDir });
	const spec = {
		name: "monitor",
		trigger: { kind: "cron", schedule: "0 9 * * *" },
		eventTypes: ["tick"],
		enabled: false,
	} as const;
	const bareMonitor = registry.add({ ...spec, name: "old-bare-monitor", model: "gemini-4-pro:high" });
	const compatibleMonitor = registry.add({
		...spec,
		name: "target-monitor",
		model: "openai-codex/gpt-6-astra:high",
	});
	database.transaction((tx) => {
		database.bindings.modelSet(tx, "discord:channel:agy-bare", "gemini-4-pro", "owner");
		database.bindings.modelSet(tx, "discord:channel:agy-preset", { preset: "gemini-4-pro:high" }, "owner");
		database.bindings.modelSet(tx, "discord:channel:gjc-profile", { preset: "sol-balanced" }, "owner");
		database.bindings.modelSet(tx, "discord:channel:target-prefixed", "openai-codex/gpt-6-astra:high", "owner");
	});
	database.close();
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	try {
		expect(await runCutover({ config, agentDir: targetState })).toBe(0);
	} finally {
		console.log = log;
		console.info = info;
	}
	const current = await Store.openReadonly(layout.db);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: await realpath(targetState),
			identity: `codex:${await realpath(targetState)}`,
		});
		expect(current.bindings.modelGet("discord:channel:agy-bare")).toBeUndefined();
		expect(current.bindings.modelGet("discord:channel:agy-preset")).toBeUndefined();
		expect(current.bindings.modelGet("discord:channel:gjc-profile")?.selection).toEqual({ preset: "sol-balanced" });
		expect(current.bindings.modelGet("discord:channel:target-prefixed")?.selection).toBe(
			"openai-codex/gpt-6-astra:high",
		);
		const rows = new Map(current.monitors.rows().map((row) => [row.monitor_id, row.model_json]));
		expect(rows.get(bareMonitor.monitorId)).toBeNull();
		expect(rows.get(compatibleMonitor.monitorId)).toBe(JSON.stringify("openai-codex/gpt-6-astra:high"));
	} finally {
		current.close();
	}
});

test("administrative cutover refuses a non-latest schema without migrating it", async () => {
	const f = await fixture();
	const raw = new Database(f.layout.db);
	raw.exec("ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version > 43");
	raw.close();
	const before = await readSnapshot(f.layout.db);
	expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(1);
	expect(await readSnapshot(f.layout.db)).toEqual(before);
	const readonly = await Store.openReadonly(f.layout.db);
	try {
		expect(readonly.schemaVersion).toBe(43);
	} finally {
		readonly.close();
	}
});

async function priorProducerFixture(options: { readonly recordToken: boolean } = { recordToken: true }) {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-cutover-producer-"));
	homes.push(root);
	const home = join(root, "home");
	const oldState = join(root, "old-state");
	const targetState = join(root, "target-state");
	await Promise.all([mkdir(home), mkdir(oldState), mkdir(targetState)]);
	await writeFile(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, engine: "codex", codex: { stateDir: targetState } }),
	);
	const config = await loadConfig({ home });
	const layout = homeLayout(home);
	const oldCanonical = await realpath(oldState);
	const targetCanonical = await realpath(targetState);
	const token = "prior-producer-token";
	const database = await Store.open(layout.db, {
		authority: { canonicalAgentDir: oldCanonical, identity: `agy:${oldCanonical}` },
	});
	database.core.metaSet(
		"agy_op:sess-1:op-1",
		JSON.stringify({
			status: "in_flight",
			submitted: true,
			commandId: "cmd-1",
			turnId: "turn-1",
			acceptedAt: 1,
			startedAt: 2,
			pid: 9101,
			...(options.recordToken ? { producerToken: token } : {}),
		}),
	);
	database.close();
	return { layout, config, targetState, oldCanonical, targetCanonical, token };
}

function priorProducerControl(token: string, killable: boolean, options: { readonly ownershipHandle?: boolean } = {}) {
	let live = true;
	const signals: Array<{ readonly pid: number; readonly signal: "SIGTERM" | "SIGKILL" }> = [];
	const control: CliProcessControl = {
		async inspect(pid): Promise<CliProducerInspection> {
			if (pid !== 9101 || !live) return { outcome: "gone" };
			return {
				outcome: "live",
				snapshot: {
					identity: "9101:start",
					command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
					async env(name) {
						return name === "GAJAEWAY_AGY_PRODUCER_TOKEN" ? { outcome: "found", value: token } : { outcome: "absent" };
					},
				},
			};
		},
		openOwnershipHandle(pid) {
			if (options.ownershipHandle === false || pid !== 9101 || !live) return undefined;
			return {
				signal(signal) {
					signals.push({ pid, signal });
					if (killable && pid === 9101) live = false;
					return true;
				},
				close() {},
			};
		},
	};
	return { control, signals, isLive: () => live };
}

test("cutover stops a surviving prior-engine producer before switching authority", async () => {
	const f = await priorProducerFixture();
	const fake = priorProducerControl(f.token, true);
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	try {
		expect(await runCutover({ config: f.config, agentDir: f.targetState, processControl: fake.control })).toBe(0);
	} finally {
		console.log = log;
		console.info = info;
	}
	expect(fake.signals).toEqual([{ pid: 9101, signal: "SIGTERM" }]);
	expect(fake.isLive()).toBe(false);
	const current = await Store.openReadonly(f.layout.db);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: f.targetCanonical,
			identity: `codex:${f.targetCanonical}`,
		});
	} finally {
		current.close();
	}
});

test("cutover refuses the authority switch when a prior producer cannot be stopped", async () => {
	const f = await priorProducerFixture();
	const fake = priorProducerControl(f.token, false);
	const before = await readSnapshot(f.layout.db);
	let clock = 1_000;
	const error = console.error;
	console.error = () => {};
	let code: number;
	try {
		code = await runCutover({
			config: f.config,
			agentDir: f.targetState,
			processControl: fake.control,
			now: () => clock,
			sleep: async (ms) => {
				clock += Math.max(ms, 10_000);
			},
		});
	} finally {
		console.error = error;
	}
	expect(code).toBe(1);
	expect(fake.signals.map((entry) => entry.signal)).toEqual(["SIGTERM", "SIGKILL"]);
	expect(fake.isLive()).toBe(true);
	expect(await readSnapshot(f.layout.db)).toEqual(before);
	expect(await Bun.file(f.layout.backupsDir).exists()).toBe(false);
	const current = await Store.openReadonly(f.layout.db);
	try {
		expect(current.bindings.authority).toEqual({
			canonicalAgentDir: f.oldCanonical,
			identity: `agy:${f.oldCanonical}`,
		});
	} finally {
		current.close();
	}
});

test("cutover never kills a process it cannot prove is the prior producer", async () => {
	const f = await priorProducerFixture({ recordToken: false });
	const fake = priorProducerControl(f.token, true);
	const before = await readSnapshot(f.layout.db);
	const errors: string[] = [];
	const error = console.error;
	console.error = (...args: unknown[]) => errors.push(args.join(" "));
	let code: number;
	try {
		code = await runCutover({ config: f.config, agentDir: f.targetState, processControl: fake.control });
	} finally {
		console.error = error;
	}
	expect(code).toBe(1);
	expect(fake.signals).toEqual([]);
	expect(errors.join("\n")).toContain("pid=9101 reason=identity_unproven");
	expect(await readSnapshot(f.layout.db)).toEqual(before);
});

test("cutover refuses the switch without signalling when a producer ownership handle is unavailable", async () => {
	const f = await priorProducerFixture();
	const fake = priorProducerControl(f.token, true, { ownershipHandle: false });
	const before = await readSnapshot(f.layout.db);
	const errors: string[] = [];
	const error = console.error;
	console.error = (...args: unknown[]) => errors.push(args.join(" "));
	let code: number;
	try {
		code = await runCutover({ config: f.config, agentDir: f.targetState, processControl: fake.control });
	} finally {
		console.error = error;
	}
	expect(code).toBe(1);
	expect(fake.signals).toEqual([]);
	expect(fake.isLive()).toBe(true);
	expect(errors.join("\n")).toContain("pid=9101 reason=ownership_handle_unavailable");
	expect(await readSnapshot(f.layout.db)).toEqual(before);
});

test("cutover treats a no-handle PID reuse snapshot mismatch as gone", async () => {
	const variants = [
		{
			name: "identity",
			identity: "9101:reused",
			command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
			token: "prior-producer-token",
		},
		{
			name: "command",
			identity: "9101:start",
			command: "/usr/bin/unrelated-workload",
			token: "prior-producer-token",
		},
		{
			name: "producer token",
			identity: "9101:start",
			command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
			token: "replacement-token",
		},
	];
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	try {
		for (const variant of variants) {
			const f = await priorProducerFixture();
			let inspections = 0;
			const control: CliProcessControl = {
				async inspect(pid): Promise<CliProducerInspection> {
					if (pid !== 9101) return { outcome: "gone" };
					inspections += 1;
					const reused = inspections > 1;
					return {
						outcome: "live",
						snapshot: {
							identity: reused ? variant.identity : "9101:start",
							command: reused
								? variant.command
								: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
							async env(name) {
								if (name !== "GAJAEWAY_AGY_PRODUCER_TOKEN") return { outcome: "absent" };
								return { outcome: "found", value: reused ? variant.token : "prior-producer-token" };
							},
						},
					};
				},
				openOwnershipHandle() {
					return undefined;
				},
			};
			const code = await runCutover({
				config: f.config,
				agentDir: f.targetState,
				processControl: control,
			});
			expect(code, variant.name).toBe(0);
			expect(inspections, variant.name).toBe(2);
		}
	} finally {
		console.log = log;
		console.info = info;
	}
});

test("cutover signals through a bound ownership handle across PID reuse", async () => {
	const f = await priorProducerFixture();
	const oldProducer = { live: true, signals: [] as Array<"SIGTERM" | "SIGKILL"> };
	const reusedProducer = { live: true, signals: [] as Array<"SIGTERM" | "SIGKILL"> };
	let current = oldProducer;
	let envCalls = 0;
	const events: string[] = [];
	const control: CliProcessControl = {
		async inspect(pid): Promise<CliProducerInspection> {
			if (pid !== 9101 || !current.live) return { outcome: "gone" };
			const inspected = current;
			return {
				outcome: "live",
				snapshot: {
					identity: inspected === oldProducer ? "9101:start" : "9101:reused",
					command:
						inspected === oldProducer
							? "/usr/local/bin/agy --input-format stream-json --output-format stream-json"
							: "/usr/bin/unrelated-workload",
					async env(name) {
						if (name !== "GAJAEWAY_AGY_PRODUCER_TOKEN") return { outcome: "absent" };
						if (inspected !== oldProducer) return { outcome: "found", value: "unrelated-token" };
						events.push(`env:${envCalls}`);
						envCalls += 1;
						if (envCalls === 2) {
							// The producer exits and its PID is reused after the final identity inspection
							// and immediately before the signal.
							current = reusedProducer;
						}
						return { outcome: "found", value: f.token };
					},
				},
			};
		},
		openOwnershipHandle(pid) {
			if (pid !== 9101 || current !== oldProducer) return undefined;
			const bound = current;
			events.push("open");
			return {
				signal(signal) {
					if (!bound.live) return false;
					events.push("signal");
					bound.signals.push(signal);
					bound.live = false;
					return true;
				},
				close() {},
			};
		},
	};
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	let code: number;
	try {
		code = await runCutover({ config: f.config, agentDir: f.targetState, processControl: control });
	} finally {
		console.log = log;
		console.info = info;
	}
	expect(code).toBe(0);
	expect(events.indexOf("open")).toBeLessThan(events.lastIndexOf("env:1"));
	expect(oldProducer.signals).toEqual(["SIGTERM"]);
	expect(reusedProducer.signals).toEqual([]);
	expect(reusedProducer.live).toBe(true);
});

test("a fresh GJC authority never consumes an AGY selector as a profile id", async () => {
	const f = await fixture();
	await writeFile(
		join(f.targetAgent, "models.yml"),
		["profiles:", "  sol-balanced:", "    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }"].join("\n"),
	);
	const writable = await Store.open(f.layout.db, { canonicalAgentDir: await realpath(f.oldAgent) });
	writable.transaction((tx) => {
		// The AGY selector an earlier build wrote back after resolving `agy-balanced`.
		writable.bindings.modelSet(tx, "discord:channel:agy-selector", { preset: "gemini-4-pro:high" }, "agy-migration");
		// A profile the target GJC catalog can resolve, and an explicit selector.
		writable.bindings.modelSet(tx, "discord:channel:gjc-profile", { preset: "sol-balanced" }, "owner");
		writable.bindings.modelSet(tx, "discord:channel:gjc-selector", "openai/gpt-6-luna", "owner");
	});
	writable.close();
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	try {
		expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(0);
	} finally {
		console.log = log;
		console.info = info;
	}
	const current = await Store.openReadonly(f.layout.db);
	try {
		expect(current.bindings.modelGet("discord:channel:agy-selector")).toBeUndefined();
		expect(current.bindings.modelGet("discord:channel:gjc-profile")?.selection).toEqual({ preset: "sol-balanced" });
		expect(current.bindings.modelGet("discord:channel:gjc-selector")?.selection).toBe("openai/gpt-6-luna");
	} finally {
		current.close();
	}
});

test("GJC cutover invalidates AGY-only direct selectors and preserves GJC-compatible ones", async () => {
	const f = await fixture();
	await writeFile(
		join(f.targetAgent, "models.yml"),
		["profiles:", "  sol-balanced:", "    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }"].join("\n"),
	);
	const writable = await Store.open(f.layout.db, { canonicalAgentDir: await realpath(f.oldAgent) });
	const registry = new MonitorRegistry(writable, { engine: "gjc", agentDir: f.targetAgent });
	const spec = {
		name: "monitor",
		trigger: { kind: "cron", schedule: "0 9 * * *" },
		eventTypes: ["tick"],
		enabled: false,
	} as const;
	const bareMonitor = registry.add({ ...spec, name: "agy-bare-monitor", model: "gemini-4-pro:high" });
	const prefixedMonitor = registry.add({
		...spec,
		name: "agy-prefixed-monitor",
		model: "google-antigravity/gemini-4-pro:high",
	});
	const compatibleMonitor = registry.add({
		...spec,
		name: "gjc-monitor",
		model: "openai/gpt-6-luna:high",
	});
	writable.transaction((tx) => {
		writable.bindings.modelSet(tx, "discord:channel:agy-bare", "gemini-4-pro:high", "owner");
		writable.bindings.modelSet(tx, "discord:channel:agy-prefixed", "google-antigravity/gemini-4-pro:high", "owner");
		writable.bindings.modelSet(tx, "discord:channel:gjc-direct", "openai/gpt-6-luna:high", "owner");
		writable.bindings.modelSet(tx, "discord:channel:gjc-profile", { preset: "sol-balanced" }, "owner");
	});
	writable.close();
	const log = console.log;
	const info = console.info;
	console.log = () => {};
	console.info = () => {};
	try {
		expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(0);
	} finally {
		console.log = log;
		console.info = info;
	}
	const current = await Store.openReadonly(f.layout.db);
	try {
		expect(current.bindings.modelGet("discord:channel:agy-bare")).toBeUndefined();
		expect(current.bindings.modelGet("discord:channel:agy-prefixed")).toBeUndefined();
		expect(current.bindings.modelGet("discord:channel:gjc-direct")?.selection).toBe("openai/gpt-6-luna:high");
		expect(current.bindings.modelGet("discord:channel:gjc-profile")?.selection).toEqual({ preset: "sol-balanced" });
		const rows = new Map(current.monitors.rows().map((row) => [row.monitor_id, row.model_json]));
		expect(rows.get(bareMonitor.monitorId)).toBeNull();
		expect(rows.get(prefixedMonitor.monitorId)).toBeNull();
		expect(rows.get(compatibleMonitor.monitorId)).toBe(JSON.stringify("openai/gpt-6-luna:high"));
	} finally {
		current.close();
	}
});
