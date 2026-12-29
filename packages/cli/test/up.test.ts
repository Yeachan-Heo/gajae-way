import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import type { GatewayStatusProbeResult } from "../src/gateway-status";
import { runUp, type UpOptions } from "../src/up";

const GJC_VERSION = "0.24.1";

function ready(...clients: string[]): GatewayStatusProbeResult {
	return {
		ok: true,
		status: {
			profileVersion: "1",
			capabilities: [],
			pid: 1,
			startedAt: "2026-01-01T00:00:00Z",
			schemaVersion: 1,
			sessions: { active: 0 },
			clients: clients.map((name) => ({ name, connectedAt: "2026-01-01T00:00:00Z", staleGeneration: false })),
		},
	};
}
const DOWN: GatewayStatusProbeResult = { ok: false, error: "down" };

interface Fixture {
	readonly home: string;
	readonly agentsDir: string;
	readonly commands: string[][];
	readonly lines: string[];
	readonly options: UpOptions;
}

/** A release directory, an isolated home, and a stack that connects once its last service starts. */
async function withFixture(run: (fixture: Fixture) => Promise<void>): Promise<void> {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-up-test-"));
	try {
		const home = join(root, "home");
		const binDir = join(root, "bin");
		const agentsDir = join(root, "agents");
		await mkdir(binDir);
		await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: GJC_VERSION } }));
		for (const binary of ["gajaeway-gateway", "gajaeway-discord", "gajaeway-slack", "gajaeway-admin"])
			await writeFile(join(binDir, binary), "");
		const commands: string[][] = [];
		const lines: string[] = [];
		let started = false;
		await run({
			home,
			agentsDir,
			commands,
			lines,
			options: {
				home,
				binDir,
				env: { HOME: root, GAJAEWAY_DISCORD_TOKEN: "discord-token-value" },
				platform: "darwin",
				log: (line) => lines.push(line),
				fetch: async (url) =>
					Response.json(
						url.endsWith("/users/@me")
							? { id: "1", username: "gajae", bot: true }
							: { id: "700", owner: { id: "4242" }, team: null, flags: 1 << 19 },
					),
				services: {
					launchAgentsDir: agentsDir,
					uid: 501,
					loginPathRunner: () => "/usr/bin",
					gjcInstallRunner: async (command, cwd) => {
						if (command.at(-1) === "--version") return { exitCode: 0, stdout: `gjc/${GJC_VERSION}\n`, stderr: "" };
						const executable = join(cwd, "node_modules", ".bin", "gjc");
						await mkdir(dirname(executable), { recursive: true });
						await writeFile(executable, "", { mode: 0o755 });
						return { exitCode: 0, stdout: "", stderr: "" };
					},
				},
				run: async (command) => {
					commands.push([...command]);
					if (command[1] === "print") return { exitCode: 113, stdout: "", stderr: "" };
					if (command[1] === "bootstrap" && command.at(-1)?.includes("adapter-")) started = true;
					return { exitCode: 0, stdout: "", stderr: "" };
				},
				probe: async () => (started ? ready("adapter-discord") : DOWN),
				sleep: async () => {},
				readyTimeoutMs: 0,
				startFirstDay: async () => true,
				accountRunner: async (command) => {
					commands.push([...command]);
					return { exitCode: 0, stdout: "OK\n", stderr: "" };
				},
			},
		});
	} finally {
		await rm(root, { recursive: true, force: true });
	}
}

const FROM_ENV = ["--from-env", "--adapters", "discord"];

describe("gajaeway up", () => {
	test("goes from an empty home to a connected adapter, in dependency order", async () => {
		await withFixture(async ({ options, commands, lines, agentsDir }) => {
			await runUp({ ...options, args: FROM_ENV });
			const verbs = commands.filter((command) => command[1] !== "print");
			expect(verbs[0]?.slice(1)).toEqual(["broker-agent", "provision", "--mode", "force"]);
			expect(verbs[1]?.at(-1)).toBe("Reply with OK.");
			expect(verbs[2]?.slice(1, 3)).toEqual(["config", "check"]);
			expect(verbs.slice(3).map((command) => command.at(-1))).toEqual([
				join(agentsDir, "dev.gajaeway.broker.plist"),
				join(agentsDir, "dev.gajaeway.gateway.plist"),
				join(agentsDir, "dev.gajaeway.adapter-discord.plist"),
			]);
			expect(await readdir(agentsDir)).not.toContain("dev.gajaeway.adapter-slack.plist");
			expect(lines.at(-2)).toContain("Ready: gateway and discord connected");
			expect(lines.at(-1)).toContain("first day");
			expect(lines.join("\n")).not.toContain("discord-token-value");
		});
	});

	test("a second run on a healthy stack changes nothing", async () => {
		await withFixture(async ({ options, commands, lines }) => {
			await runUp({ ...options, args: FROM_ENV });
			commands.length = 0;
			await runUp(options);
			expect(commands).toEqual([]);
			expect(lines.at(-1)).toContain("Ready:");
		});
	});

	test("an adapter that never connects is a failure naming its log", async () => {
		await withFixture(async ({ options, home, lines }) => {
			let probes = 0;
			const probe = async () => (probes++ === 0 ? DOWN : ready());
			await expect(runUp({ ...options, args: FROM_ENV, probe })).rejects.toThrow(
				join(home, "adapter-discord.stderr.log"),
			);
			expect(lines.join("\n")).not.toContain("Ready:");
		});
	});

	test("a failed sign-in copy stops before any service starts", async () => {
		await withFixture(async ({ options, commands }) => {
			const accountRunner: UpOptions["accountRunner"] = async () => ({
				exitCode: 1,
				stdout: "",
				stderr: "copy failed",
			});
			await expect(runUp({ ...options, args: FROM_ENV, accountRunner })).rejects.toThrow("copy failed");
			expect(commands.some((command) => command[0] === "launchctl")).toBe(false);
		});
	});

	test("a model that does not answer stops before any service starts and names the remedy", async () => {
		await withFixture(async ({ options, commands, lines }) => {
			const accountRunner: UpOptions["accountRunner"] = async (command) =>
				command.includes("-p")
					? { exitCode: 1, stdout: "", stderr: "No API key found" }
					: { exitCode: 0, stdout: "", stderr: "" };
			await expect(runUp({ ...options, args: FROM_ENV, accountRunner })).rejects.toThrow("gajaeway login");
			expect(commands.some((command) => command[0] === "launchctl")).toBe(false);
			expect(lines.join("\n")).not.toContain("Ready:");
		});
	});

	test("without options an unconfigured home continues in the browser", async () => {
		await withFixture(async ({ options, commands }) => {
			let opened = 0;
			await runUp({ ...options, onboard: async () => void opened++ });
			expect(opened).toBe(1);
			expect(commands).toEqual([]);
		});
	});

	test("an already provisioned broker is not overwritten", async () => {
		await withFixture(async ({ options, home, commands }) => {
			const manifest = homeLayout(home).brokerProvisionManifest;
			await mkdir(dirname(manifest), { recursive: true });
			await writeFile(manifest, "{}");
			await runUp({ ...options, args: FROM_ENV });
			expect(commands.some((command) => command.includes("provision"))).toBe(false);
		});
	});

	test("refuses to take over services that belong to another home", async () => {
		await withFixture(async ({ options, home, agentsDir, commands }) => {
			await runUp({ ...options, args: FROM_ENV });
			commands.length = 0;
			await expect(runUp({ ...options, home: `${home}-other`, args: FROM_ENV })).rejects.toThrow(
				`already runs the gateway for ${home}`,
			);
			expect(commands).toEqual([]);
			expect(await readdir(agentsDir)).toContain("dev.gajaeway.gateway.plist");
		});
	});

	test("a disabled message content intent is rejected before anything is written", async () => {
		await withFixture(async ({ options, home }) => {
			const fetch: UpOptions["fetch"] = async (url) =>
				Response.json(url.endsWith("/users/@me") ? { id: "1", bot: true } : { id: "700", flags: 0 });
			await expect(runUp({ ...options, args: FROM_ENV, fetch })).rejects.toThrow("MESSAGE CONTENT INTENT is off");
			expect(await Bun.file(join(home, "config.json")).exists()).toBe(false);
		});
	});

	test("a new home takes part everywhere; an existing one keeps its policy", async () => {
		await withFixture(async ({ options, home }) => {
			await runUp({ ...options, args: FROM_ENV });
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config).toMatchObject({
				proactive: true,
				dmPolicy: "open",
				channels: { "discord:*": { engagement: "open" } },
			});
		});
		await withFixture(async ({ options, home }) => {
			await mkdir(home, { recursive: true });
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }));
			await runUp({ ...options, args: FROM_ENV });
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			for (const key of ["proactive", "dmPolicy", "channels"]) expect(config).not.toHaveProperty(key);
		});
	});

	test("a first session that cannot start does not fail a connected stack", async () => {
		await withFixture(async ({ options, lines }) => {
			const startFirstDay = async () => {
				throw new Error("socket closed");
			};
			await runUp({ ...options, args: FROM_ENV, startFirstDay });
			expect(lines.at(-1)).toContain("within 30 minutes");
		});
	});

	test("starts systemd units together on linux", async () => {
		await withFixture(async ({ options, home, commands }) => {
			let probes = 0;
			await runUp({
				...options,
				args: FROM_ENV,
				platform: "linux",
				services: { ...options.services, unitDir: join(home, "..", "units") },
				probe: async () => (probes++ === 0 ? DOWN : ready("adapter-discord")),
			});
			expect(commands.at(-1)).toEqual([
				"systemctl",
				"--user",
				"enable",
				"--now",
				"gajaeway-broker.service",
				"gajaeway-gateway.service",
				"gajaeway-adapter-discord.service",
			]);
		});
	});
});
