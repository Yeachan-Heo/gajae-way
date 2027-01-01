import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, readlink, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import type { GjcInstallRunner } from "../src/gjc-install";
import {
	BROKER_UNIT,
	discoverLoginPath,
	GATEWAY_UNIT,
	installPinnedGjcForServices,
	installServices,
	removeStaleServices,
	restartOrder,
	restartStackCommands,
	retireBrokerService,
	servicePinManifest,
	serviceSpecs,
	systemdUnitName,
} from "../src/services";

async function configuredHome(): Promise<{ home: string; cleanup: () => Promise<void> }> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-services-"));
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }), "utf8");
	return { home, cleanup: () => rm(home, { recursive: true, force: true }) };
}

async function generate(platform: "darwin" | "linux") {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
	const written = new Map<string, string>();
	const paths = await installServices({
		binDir,
		platform,
		unitDir: join(home, "units"),
		launchAgentsDir: join(home, "agents"),
		env: { HOME: home, GAJAEWAY_HOME: home, SHELL: "/bin/sh" },
		loginPath: undefined,
		loginPathRunner: () => "/usr/bin:/bin",
		writeFile: (path, contents) => {
			written.set(path, contents);
		},
	} as Parameters<typeof installServices>[0]);
	return { home, paths, written, cleanup };
}

test("a linux install writes one bound systemd user unit per service", async () => {
	const { home, paths, written, cleanup } = await generate("linux");
	try {
		expect(paths).toHaveLength(serviceSpecs().length);
		for (const spec of serviceSpecs()) {
			const unitPath = join(home, "units", systemdUnitName(spec));
			expect(paths).toContain(unitPath);
			const unit = written.get(unitPath) ?? "";
			expect(unit).toContain("[Service]");
			expect(unit).toContain(`Environment="GAJAEWAY_HOME=${home}"`);
			if (spec.id === "broker") {
				expect(unit).toContain(`ConditionPathExists=${join(home, "broker", "provision", "manifest.json")}\n`);
				// broker.env reaches the child only through the host's validated read, never the
				// service manager, so it cannot replace GAJAEWAY_HOME before config loads.
				expect(unit).not.toContain("EnvironmentFile");
				expect(unit).not.toContain("broker.env");
				expect(unit).toContain("Restart=always");
				expect(unit).toContain("RestartSec=2s");
				expect(unit).toContain("KillMode=control-group");
				expect(unit).toContain("SuccessExitStatus=143\n");
				expect(unit).toContain("TimeoutStartSec=60s");
				expect(unit).toContain("TimeoutStopSec=30s");
			} else if (spec.id === "gateway") {
				expect(unit).toContain(`Wants=${BROKER_UNIT}`);
				expect(unit).toContain(`After=${BROKER_UNIT}`);
				expect(unit).not.toContain("Requires=");
				expect(unit).toContain("KillMode=mixed");
				expect(unit).toContain("TimeoutStartSec=60s");
				expect(unit).toContain("TimeoutStopSec=40s");
			} else {
				expect(unit).toContain(`BindsTo=${GATEWAY_UNIT}`);
				expect(unit).toContain(`After=${GATEWAY_UNIT}`);
				expect(unit).toContain(`PartOf=${GATEWAY_UNIT}`);
				expect(unit).toContain(`WantedBy=${GATEWAY_UNIT}`);
				expect(unit).not.toContain("KillMode=process");
				expect(unit).toContain("TimeoutStartSec=60s");
				expect(unit).toContain("TimeoutStopSec=60s");
			}
		}
	} finally {
		await cleanup();
	}
});

test("a linux agy install with the attached server keeps the broker unit without the gjc provisioning gate", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const written = new Map<string, string>();
	try {
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");
		await mkdir(binDir);
		for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
		const paths = await installServices({
			binDir,
			platform: "linux",
			unitDir: join(home, "units"),
			env: { HOME: home, GAJAEWAY_HOME: home },
			loginPathRunner: () => "/usr/bin:/bin",
			writeFile: (path, contents) => {
				written.set(path, contents);
			},
		});
		const brokerPath = join(home, "units", BROKER_UNIT);
		expect(paths).toContain(brokerPath);
		expect(written.get(brokerPath)).not.toContain("ConditionPathExists=");
		// The gateway still wants/orders the broker unit on agy installs.
		const gateway = written.get(join(home, "units", GATEWAY_UNIT)) ?? "";
		expect(gateway).toContain(`Wants=${BROKER_UNIT}`);
		expect(gateway).toContain(`After=${BROKER_UNIT}`);
	} finally {
		await cleanup();
	}
});

test("a darwin install still writes launch agents, not units", async () => {
	const { home, paths, written, cleanup } = await generate("darwin");
	try {
		expect(paths).toHaveLength(serviceSpecs().length);
		for (const path of paths) {
			expect(path.startsWith(join(home, "agents"))).toBe(true);
			expect(path.endsWith(".plist")).toBe(true);
			const contents = [...written.values()].find((candidate) =>
				candidate.includes(path.split("/").at(-1)?.replace(".plist", "") ?? ""),
			);
			expect(contents).toBeDefined();
			expect(contents).toContain("<key>RunAtLoad</key><true/>");
			expect(contents).toContain("<key>KeepAlive</key><true/>");
			expect(contents).not.toContain("AbandonProcessGroup");
		}
	} finally {
		await cleanup();
	}
});

test("a darwin update skips a launch agent when its binary is missing", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const written = new Map<string, string>();
	try {
		await mkdir(binDir);
		await writeFile(join(binDir, "gajaeway-gateway"), "gateway stub");
		const paths = await installServices({
			binDir,
			platform: "darwin",
			launchAgentsDir: join(home, "agents"),
			env: { HOME: home, GAJAEWAY_HOME: home },
			configuredAdaptersOnly: true,
			loginPathRunner: () => "/usr/bin:/bin",
			writeFile: (path, contents) => {
				written.set(path, contents);
			},
		});

		expect(paths).toContain(join(home, "agents", "dev.gajaeway.gateway.plist"));
		expect(paths).not.toContain(join(home, "agents", "dev.gajaeway.admin.plist"));
		expect(written.has(join(home, "agents", "dev.gajaeway.admin.plist"))).toBe(false);
	} finally {
		await cleanup();
	}
});

test("compareAndWrite leaves unchanged service definitions untouched", async () => {
	const { home, cleanup } = await configuredHome();
	const unitDir = join(home, "units");
	const binDir = join(home, "bin");
	let writes = 0;
	const write = async (path: string, contents: string) => {
		writes++;
		await writeFile(path, contents, "utf8");
	};
	const options = {
		binDir,
		unitDir,
		platform: "linux" as const,
		env: { HOME: home, GAJAEWAY_HOME: home },
		loginPathRunner: () => "/usr/bin:/bin",
		writeFile: write,
	};
	try {
		await mkdir(binDir);
		for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
		await installServices(options);
		expect(writes).toBe(serviceSpecs().length);
		writes = 0;
		await installServices({ ...options, compareAndWrite: true });
		expect(writes).toBe(0);
	} finally {
		await cleanup();
	}
});
test("an unsupported platform is refused by name", async () => {
	const { home, cleanup } = await configuredHome();
	try {
		await expect(
			installServices({
				binDir: join(home, "bin"),
				env: { HOME: home, GAJAEWAY_HOME: home },
				platform: "plan9" as never,
				writeFile: () => {},
			}),
		).rejects.toThrow("unsupported service platform: plan9");
	} finally {
		await cleanup();
	}
});

test("restart-stack is one systemctl call on linux and an ordered kickstart chain on darwin", () => {
	expect(restartStackCommands("linux")).toEqual([
		["systemctl", "--user", "restart", BROKER_UNIT],
		["systemctl", "--user", "restart", GATEWAY_UNIT],
	]);

	const darwin = restartStackCommands("darwin", 501);
	expect(darwin[0]).toEqual(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
	expect(darwin.at(-1)).toEqual(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.gateway"]);
	expect(darwin).toHaveLength(serviceSpecs().length);
	const gatewayIndex = darwin.findIndex((command) => command[3] === "gui/501/dev.gajaeway.gateway");
	for (const spec of serviceSpecs().filter((candidate) => candidate.dependsOnGateway)) {
		expect(darwin).toContainEqual(["launchctl", "kickstart", "-k", `gui/501/${spec.label}`]);
		expect(darwin.findIndex((command) => command[3] === `gui/501/${spec.label}`)).toBeLessThan(gatewayIndex);
	}
	// bootout removes the job and leaves the bot offline with no automatic recovery.
	expect(darwin.flat()).not.toContain("bootout");
});

test("discoverLoginPath uses SHELL when set and executable", async () => {
	const env = { SHELL: "/bin/sh" };
	let ranCommand: string[] | undefined;
	const runner = async (command: readonly string[]) => {
		ranCommand = [...command];
		if (command[0] === "/bin/sh") return "exported PATH value";
		throw new Error("not reached");
	};

	const result = await discoverLoginPath(env, runner);

	expect(result).toBe("exported PATH value");
	expect(ranCommand).toEqual(["/bin/sh", "-lc", 'printf %s "$PATH"']);
});

function recordingRunner(succeedOn?: string) {
	const ran: string[] = [];
	const runner = async (command: readonly string[]) => {
		ran.push(command[0] ?? "");
		expect(command.slice(1)).toEqual(["-lc", 'printf %s "$PATH"']);
		if (command[0] === succeedOn) return `PATH from ${succeedOn}`;
		throw new Error(`ENOENT: posix_spawn '${command[0]}'`);
	};
	return { ran, runner };
}

test("discoverLoginPath with SHELL unset uses the passwd shell, never /bin/zsh", async () => {
	const { ran, runner } = recordingRunner("/usr/bin/fish");
	const result = await discoverLoginPath({}, runner, () => "/usr/bin/fish");
	expect(result).toBe("PATH from /usr/bin/fish");
	expect(ran).toEqual(["/usr/bin/fish"]);
});

test("discoverLoginPath falls back SHELL -> passwd shell -> /bin/bash -> /bin/sh", async () => {
	const { ran, runner } = recordingRunner("/bin/sh");
	const result = await discoverLoginPath({ SHELL: "/opt/missing/zsh" }, runner, () => "/usr/bin/fish");
	expect(result).toBe("PATH from /bin/sh");
	expect(ran).toEqual(["/opt/missing/zsh", "/usr/bin/fish", "/bin/bash", "/bin/sh"]);
});

test("discoverLoginPath tries each shell once when SHELL equals the passwd shell", async () => {
	const { ran, runner } = recordingRunner();
	await discoverLoginPath({ SHELL: "/bin/bash" }, runner, () => "/bin/bash");
	expect(ran).toEqual(["/bin/bash", "/bin/sh"]);
});

test("discoverLoginPath returns an empty login PATH instead of throwing when no shell runs", async () => {
	const { ran, runner } = recordingRunner();
	expect(await discoverLoginPath({}, runner, () => undefined)).toBe("");
	expect(ran).toEqual(["/bin/bash", "/bin/sh"]);
	expect(ran).not.toContain("/bin/zsh");
});

test("installServices succeeds even when shell discovery returns empty", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const written = new Map<string, string>();
	try {
		await mkdir(binDir);
		for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");

		const failingRunner = async () => {
			throw new Error("shell discovery failed");
		};

		const paths = await installServices({
			binDir,
			platform: "linux",
			unitDir: join(home, "units"),
			env: { HOME: home, GAJAEWAY_HOME: home },
			loginPathRunner: failingRunner,
			writeFile: (path, contents) => {
				written.set(path, contents);
			},
		});

		// Should still write all units using FALLBACK_PATH_DIRS.
		expect(paths).toHaveLength(serviceSpecs().length);
		expect(written.size).toBe(serviceSpecs().length);

		// Verify at least one unit was written and contains fallback paths.
		const firstUnit = [...written.values()][0] ?? "";
		expect(firstUnit).toContain("/usr/local/bin");
		expect(firstUnit).toContain("/usr/bin");
		expect(firstUnit).toContain("/bin");
	} finally {
		await cleanup();
	}
});

function stubGjcRunner(installed: string[]): GjcInstallRunner {
	return async (command, cwd) => {
		if (command[0] === "bun") {
			const dependency = (
				JSON.parse(await readFile(join(cwd, "package.json"), "utf8")) as {
					dependencies: { "gajae-code": string };
				}
			).dependencies["gajae-code"];
			installed.push(dependency);
			await mkdir(join(cwd, "node_modules", ".bin"), { recursive: true });
			await writeFile(join(cwd, "node_modules", ".bin", "gjc"), dependency);
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		return { exitCode: 0, stdout: `gjc/${await readFile(command[0] as string, "utf8")}`, stderr: "" };
	};
}

async function pinFile(dir: string, name: string, version?: string): Promise<string> {
	const path = join(dir, name);
	await writeFile(path, JSON.stringify(version === undefined ? { name } : { name, gjc: { version } }));
	return path;
}

test("installPinnedGjcForServices installs the manifest's pin into the private prefix", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-service-pin-"));
	try {
		const installed: string[] = [];
		const manifestPath = await pinFile(dir, "release.json", "0.19.0");
		const version = await installPinnedGjcForServices({
			home: dir,
			manifestPath,
			runner: stubGjcRunner(installed),
		});
		expect(version).toBe("0.19.0");
		expect(installed).toEqual(["0.19.0"]);
		expect(await readlink(homeLayout(dir).gjcCurrent)).toBe("0.19.0");
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});

test("installPinnedGjcForServices propagates an install failure instead of retrying elsewhere", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-service-pin-"));
	try {
		const commands: string[][] = [];
		const failing: GjcInstallRunner = async (command) => {
			commands.push([...command]);
			return { exitCode: 1, stdout: "", stderr: "registry unavailable" };
		};
		const manifestPath = await pinFile(dir, "release.json", "0.19.0");
		await expect(installPinnedGjcForServices({ home: dir, manifestPath, runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		expect(commands).toHaveLength(1);
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});

test("installPinnedGjcForServices refuses a manifest without a pin instead of using another one", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-service-pin-"));
	try {
		for (const manifestPath of [join(dir, "missing.json"), await pinFile(dir, "nopin.json")]) {
			const installed: string[] = [];
			await expect(
				installPinnedGjcForServices({ home: dir, manifestPath, runner: stubGjcRunner(installed) }),
			).rejects.toThrow(manifestPath);
			expect(installed).toEqual([]);
		}
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});

test("servicePinManifest names the release manifest beside the target binaries", () => {
	expect(servicePinManifest("~/bin", { HOME: "/home/op" })).toBe("/home/op/bin/package.json");
});

test("service repair installs the target release manifest's pin, not the checkout pin", async () => {
	const binDir = await mkdtemp(join(tmpdir(), "gajaeway-service-target-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-service-home-"));
	try {
		await writeFile(join(binDir, "package.json"), JSON.stringify({ name: "gajaeway", gjc: { version: "0.19.3" } }));
		const installed: string[] = [];
		const version = await installPinnedGjcForServices({
			home,
			manifestPath: servicePinManifest(binDir, { HOME: "/home/op" }),
			runner: stubGjcRunner(installed),
		});
		expect(version).toBe("0.19.3");
		expect(installed).toEqual(["0.19.3"]);
	} finally {
		await rm(binDir, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});

test("service repair fails closed when a bin dir other than this checkout has no release manifest", async () => {
	const binDir = await mkdtemp(join(tmpdir(), "gajaeway-service-target-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-service-home-"));
	try {
		// The checkout still carries its own pin; it must not be installed for a target
		// that cannot supply one, because that target's broker would refuse to start.
		const installed: string[] = [];
		await expect(
			installPinnedGjcForServices({
				home,
				manifestPath: servicePinManifest(binDir, { HOME: "/home/op" }),
				runner: stubGjcRunner(installed),
			}),
		).rejects.toThrow(join(binDir, "package.json"));
		expect(installed).toEqual([]);
		expect(await Bun.file(homeLayout(home).gjcCurrent).exists()).toBe(false);
	} finally {
		await rm(binDir, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});

test("an embedded or external-server agy install removes a stale linux broker unit and drops gateway dependency", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const unitDir = join(home, "units");
	const written = new Map<string, string>();
	const commands: string[][] = [];
	try {
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { serverMode: "embedded" } }),
			"utf8",
		);
		await mkdir(binDir);
		await mkdir(unitDir);
		for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
		const brokerPath = join(unitDir, BROKER_UNIT);
		await writeFile(brokerPath, "[Service]\n", "utf8");
		const paths = await installServices({
			binDir,
			platform: "linux",
			unitDir,
			env: { HOME: home, GAJAEWAY_HOME: home },
			loginPathRunner: () => "/usr/bin:/bin",
			writeFile: (path, contents) => {
				written.set(path, contents);
			},
			run: async (command) => {
				commands.push([...command]);
				return 0;
			},
		});
		expect(paths).not.toContain(brokerPath);
		expect(await Bun.file(brokerPath).exists()).toBe(false);
		expect(commands).toContainEqual(["systemctl", "--user", "disable", "--now", BROKER_UNIT]);
		expect(commands).toContainEqual(["systemctl", "--user", "daemon-reload"]);
		const gateway = written.get(join(unitDir, GATEWAY_UNIT)) ?? "";
		expect(gateway).not.toContain(`Wants=${BROKER_UNIT}`);
		expect(gateway).not.toContain(`After=${BROKER_UNIT}`);
	} finally {
		await cleanup();
	}
});

test("an external-server agy install unloads and removes a stale darwin broker launch agent", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const agentsDir = join(home, "agents");
	const written = new Map<string, string>();
	const commands: string[][] = [];
	try {
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { attachExternalServer: true } }),
			"utf8",
		);
		await mkdir(binDir);
		await mkdir(agentsDir);
		for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
		const brokerPath = join(agentsDir, "dev.gajaeway.broker.plist");
		await writeFile(brokerPath, "<plist/>", "utf8");
		const paths = await installServices({
			binDir,
			platform: "darwin",
			launchAgentsDir: agentsDir,
			uid: 501,
			env: { HOME: home, GAJAEWAY_HOME: home, SHELL: "/bin/sh" },
			loginPathRunner: () => "/usr/bin:/bin",
			writeFile: (path, contents) => {
				written.set(path, contents);
			},
			run: async (command) => {
				commands.push([...command]);
				return 0;
			},
		});
		expect(paths).not.toContain(brokerPath);
		expect(await Bun.file(brokerPath).exists()).toBe(false);
		expect(commands).toEqual([
			["launchctl", "print", "gui/501/dev.gajaeway.broker"],
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
		]);
	} finally {
		await cleanup();
	}
});

test("restart commands and order omit the broker for embedded/external agy server modes", () => {
	expect(restartStackCommands("linux", undefined, { skipBrokerUnit: true })).toEqual([
		["systemctl", "--user", "restart", GATEWAY_UNIT],
	]);
	expect(restartOrder("darwin", { skipBrokerUnit: true }).map((spec) => spec.id)).not.toContain("broker");
});

test("Darwin stale cleanup fails when launchctl print fails ambiguously and bootout cannot retire an adapter", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const agentsDir = join(home, "agents");
	const adapter = serviceSpecs().find((spec) => spec.id === "adapter-discord");
	if (adapter === undefined) throw new Error("adapter service spec not found");
	const plistPath = join(agentsDir, `dev.gajaeway.${adapter.id}.plist`);
	const commands: string[][] = [];
	try {
		await mkdir(binDir);
		await mkdir(agentsDir);
		await writeFile(join(binDir, adapter.binary), "stub");
		await writeFile(plistPath, "stale adapter definition");
		await expect(
			removeStaleServices({
				binDir,
				home,
				platform: "darwin",
				uid: 501,
				launchAgentsDir: agentsDir,
				env: { HOME: home, GAJAEWAY_HOME: home },
				run: async (command) => {
					commands.push([...command]);
					return 1;
				},
			}),
		).rejects.toThrow(`could not confirm retirement of gui/501/${adapter.label}`);
		expect(commands).toEqual([
			["launchctl", "print", `gui/501/${adapter.label}`],
			["launchctl", "bootout", `gui/501/${adapter.label}`],
		]);
		expect(await Bun.file(plistPath).exists()).toBe(true);
	} finally {
		await cleanup();
	}
});

test("an external-server agy install fails when the stale darwin broker agent cannot be retired", async () => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const agentsDir = join(home, "agents");
	const commands: string[][] = [];
	try {
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { attachExternalServer: true } }),
			"utf8",
		);
		await mkdir(binDir);
		await mkdir(agentsDir);
		const brokerPath = join(agentsDir, "dev.gajaeway.broker.plist");
		await writeFile(brokerPath, "<plist/>", "utf8");
		await expect(
			installServices({
				binDir,
				platform: "darwin",
				launchAgentsDir: agentsDir,
				uid: 501,
				env: { HOME: home, GAJAEWAY_HOME: home, SHELL: "/bin/sh" },
				loginPathRunner: () => "/usr/bin:/bin",
				run: async (command) => {
					commands.push([...command]);
					return command[1] === "print" ? 1 : 3;
				},
			}),
		).rejects.toThrow("could not confirm retirement of gui/501/dev.gajaeway.broker");
		expect(commands).toEqual([
			["launchctl", "print", "gui/501/dev.gajaeway.broker"],
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
		]);
		expect(await Bun.file(brokerPath).exists()).toBe(true);
	} finally {
		await cleanup();
	}
});

test("Darwin broker retirement distinguishes an absent definition from an unresolved retirement", async () => {
	const { home, cleanup } = await configuredHome();
	const agentsDir = join(home, "agents");
	const brokerPath = join(agentsDir, "dev.gajaeway.broker.plist");
	const base = {
		platform: "darwin" as const,
		launchAgentsDir: agentsDir,
		uid: 501,
		env: { HOME: home },
	};
	try {
		await mkdir(agentsDir);
		const absentCommands: string[][] = [];
		expect(
			await retireBrokerService({
				...base,
				run: async (command) => {
					absentCommands.push([...command]);
					return 0;
				},
			}),
		).toBe(false);
		expect(absentCommands).toEqual([]);
		await writeFile(brokerPath, "<plist/>", "utf8");
		await expect(
			retireBrokerService({
				...base,
				run: async (command) => (command[1] === "print" ? 1 : 3),
			}),
		).rejects.toThrow("could not confirm retirement of gui/501/dev.gajaeway.broker");
		expect(await Bun.file(brokerPath).exists()).toBe(true);
	} finally {
		await cleanup();
	}
});

test.each([
	{ name: "the job is not loaded", print: 113, bootout: 3 },
	{ name: "bootout succeeds after an ambiguous print", print: 1, bootout: 0 },
])("Darwin stale cleanup unlinks an adapter plist when $name", async ({ print, bootout }) => {
	const { home, cleanup } = await configuredHome();
	const binDir = join(home, "bin");
	const agentsDir = join(home, "agents");
	const adapter = serviceSpecs().find((spec) => spec.id === "adapter-discord");
	if (adapter === undefined) throw new Error("adapter service spec not found");
	const plistPath = join(agentsDir, `dev.gajaeway.${adapter.id}.plist`);
	try {
		await mkdir(binDir);
		await mkdir(agentsDir);
		await writeFile(join(binDir, adapter.binary), "stub");
		await writeFile(plistPath, "stale adapter definition");
		await removeStaleServices({
			binDir,
			home,
			platform: "darwin",
			uid: 501,
			launchAgentsDir: agentsDir,
			env: { HOME: home, GAJAEWAY_HOME: home },
			run: async (command) => (command[1] === "print" ? print : bootout),
		});
		expect(await Bun.file(plistPath).exists()).toBe(false);
	} finally {
		await cleanup();
	}
});
