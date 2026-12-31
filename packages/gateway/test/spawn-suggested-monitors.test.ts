import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runSpawn } from "../../cli/src/spawn";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, validateSpec } from "../src/monitors/registry";
import { Store } from "../src/store";
import { ScriptedSessionPort } from "./session-port.fake";

function firstEventType(eventTypes: readonly string[]): string {
	const eventType = eventTypes[0];
	if (eventType === undefined) throw new Error("monitor has no event type");
	return eventType;
}

function first<T>(items: readonly T[]): T {
	const item = items[0];
	if (item === undefined) throw new Error("expected at least one item");
	return item;
}

test("suggested backlog.watch and maintenance monitor specs deliver repository and instruction to the authoring turn", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitor-bind-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitor-bind-home-"));
	const isolated = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitor-bind-user-"));
	try {
		const repo = join(root, "api");
		await mkdir(join(repo, ".git"), { recursive: true });
		const runCommand = async (argv: readonly string[]) => {
			const joined = argv.join(" ");
			if (joined.includes("config --global --get")) return { exitCode: 1, stdout: "" };
			if (joined.includes(repo)) {
				if (joined.includes("remote get-url")) return { exitCode: 0, stdout: "git@github.com:Owner/api.git\n" };
				if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: "main\n" };
				if (joined.includes("log ")) return { exitCode: 0, stdout: "1798500000\n" };
			}
			return { exitCode: 1, stdout: "" };
		};
		const spawn = await runSpawn(["--scan-dir", repo, "--lang", "en", "--dry-run"], {
			home,
			env: { ...process.env, HOME: isolated, GAJAEWAY_HOME: isolated, USER: "Owner", USERNAME: "Owner" },
			runCommand,
			log: () => {},
		});
		expect(spawn.profile.repos[0]?.path).toBe(repo);
		const backlog = spawn.profile.suggestedMonitors.find((item) => item.spec.eventTypes.includes("backlog.watch"));
		expect(backlog).toBeDefined();
		if (!backlog) throw new Error("missing backlog.watch suggestion");
		const backlogSpec = backlog.spec;
		expect(() => validateSpec(backlogSpec)).not.toThrow();
		expect(backlogSpec.canonicalRepository).toBe(`:local:${repo}`);
		expect(backlogSpec.instruction).toContain(repo);
		expect(backlogSpec.instruction).toContain("[SILENT]");
		expect(backlogSpec.instruction).toContain("if the response format requires a deliver field");
		expect(backlogSpec.instruction).toContain("otherwise use the note `[SILENT]`");

		const database = await Store.open(join(home, "gateway.db"));
		try {
			const registry = new MonitorRegistry(database);
			const prompts: string[] = [];
			const sessionPort = new ScriptedSessionPort({
				onSend: (input, scripted) => {
					prompts.push(input.text);
					const marker = "entry per event: ";
					const payload = input.text.slice(input.text.lastIndexOf(marker) + marker.length);
					const events = JSON.parse(payload) as Array<{ eventId: string }>;
					scripted.complete(
						input.opRef,
						JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: true }))),
					);
				},
			});
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort,
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
			});
			const waitForNextPrompt = async (before: number): Promise<string> => {
				const deadline = Date.now() + 2_000;
				while (prompts.length === before && Date.now() < deadline) await Bun.sleep(10);
				expect(prompts.length).toBe(before + 1);
				return first(prompts.slice(before));
			};
			const backlogMonitor = registry.add(backlogSpec, { canonicalRepositoryAuthority: true });
			expect(backlogMonitor.canonicalRepository).toBe(`:local:${repo}`);
			expect(backlogMonitor.instruction).toBe(backlogSpec.instruction);
			pipeline.submit(backlogMonitor.monitorId, firstEventType(backlogMonitor.eventTypes), {
				at: "2026-12-29T00:00:00.000Z",
			});
			const backlogPrompt = await waitForNextPrompt(0);
			expect(backlogPrompt).toContain(`Task: ${backlogSpec.instruction}`);
			expect(backlogPrompt).toContain(repo);
			expect(backlogPrompt).toContain("[SILENT]");

			// Built-in maintenance guidance covers the memory monitors even without a custom instruction.
			for (const eventType of ["memory.canonicalize", "memory.audit"] as const) {
				const suggestion = spawn.profile.suggestedMonitors.find((item) => item.spec.eventTypes.includes(eventType));
				expect(suggestion).toBeDefined();
				if (!suggestion) throw new Error(`missing ${eventType} suggestion`);
				expect(() => validateSpec(suggestion.spec)).not.toThrow();
				const monitor = registry.add(suggestion.spec);
				const before = prompts.length;
				pipeline.submit(monitor.monitorId, firstEventType(monitor.eventTypes), {
					at: "2026-12-29T00:00:00.000Z",
				});
				const prompt = await waitForNextPrompt(before);
				expect(prompt).toContain(`For ${eventType} events:`);
			}
			await pipeline.drain();
		} finally {
			database.close();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
		await rm(isolated, { recursive: true, force: true });
	}
});

test("spawn dry-run suggested monitor specs pass validateSpec", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitors-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitors-home-"));
	try {
		const repo = join(root, "demo-repo");
		await mkdir(join(repo, ".git"), { recursive: true });
		const runCommand = async (argv: readonly string[]) => {
			const joined = argv.join(" ");
			if (joined.includes("config --get")) return { exitCode: 1, stdout: "" };
			if (joined.includes("remote get-url")) return { exitCode: 0, stdout: "git@github.com:Owner/demo-repo.git\n" };
			if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: "main\n" };
			if (joined.includes("log ")) return { exitCode: 0, stdout: "1798000000\n" };
			return { exitCode: 1, stdout: "" };
		};
		const res = await runSpawn(["--scan-dir", root, "--dry-run"], {
			home,
			runCommand,
			env: { ...process.env, HOME: home, GAJAEWAY_HOME: home, USER: "Owner", USERNAME: "Owner" },
			log: () => {},
		});
		expect(res.profile.suggestedMonitors.length).toBeGreaterThan(0);
		for (const suggested of res.profile.suggestedMonitors) {
			expect(() => validateSpec(suggested.spec)).not.toThrow();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});

test("spawn backlog.watch suggestions pass validateSpec", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitors-bind-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-monitors-bind-home-"));
	try {
		const firstRepo = join(root, "collision-a", "api");
		const secondRepo = join(root, "collision-b", "api");
		const underscore = join(root, "my_repo");
		await mkdir(join(root, "collision-a"), { recursive: true });
		await mkdir(join(root, "collision-b"), { recursive: true });
		for (const repo of [firstRepo, secondRepo, underscore]) await mkdir(join(repo, ".git"), { recursive: true });
		const remotes: Record<string, string> = {
			[firstRepo]: "git@github.com:Owner/api.git\nmain\n1798500000",
			[secondRepo]: "git@github.com:Other/api.git\nmain\n1798400000",
			[underscore]: "git@github.com:Owner/my_repo.git\nmain\n1798300000",
		};
		const runCommand = async (argv: readonly string[]) => {
			const joined = argv.join(" ");
			if (joined.includes("config --global --get user.name")) return { exitCode: 0, stdout: "Owner\n" };
			if (joined.includes("config --global --get user.email")) return { exitCode: 0, stdout: "owner@example.com\n" };
			if (joined.includes("config --get")) return { exitCode: 1, stdout: "" };
			for (const [path, payload] of Object.entries(remotes)) {
				if (!joined.includes(path)) continue;
				const line = payload.split("\n");
				if (joined.includes("remote get-url")) return { exitCode: 0, stdout: `${line[0] ?? ""}\n` };
				if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: `${line[1] ?? ""}\n` };
				if (joined.includes("log ")) return { exitCode: 0, stdout: `${line[2] ?? "1798000000"}\n` };
			}
			return { exitCode: 1, stdout: "" };
		};
		const res = await runSpawn(["--scan-dir", root, "--lang", "en", "--dry-run"], {
			home,
			env: { ...process.env, HOME: home, GAJAEWAY_HOME: home, USER: "Owner", USERNAME: "Owner" },
			runCommand,
			log: () => {},
		});
		const backlog = res.profile.suggestedMonitors.filter((item) => item.spec.eventTypes.includes("backlog.watch"));
		expect(backlog).toHaveLength(2);
		for (const item of backlog) {
			expect(() => validateSpec(item.spec)).not.toThrow();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});
