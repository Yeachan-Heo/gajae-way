import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import {
	openProcessOwnershipHandle,
	type ProcessOwnershipHandle,
	readUpStopControl,
	requestUpStopControl,
	resolveUpStopDirectory,
	UP_STOP_DIRECTORY_ENV,
	UP_STOP_TOKEN_ENV,
} from "@gajae-gateway/home";
import { SetupError } from "../src/setup";
import {
	gatewayProbeStateFromStatus,
	matchesUpLaunchCommandText,
	parsePsLaunchProcesses,
	parseUpArgs,
	psParentCarriesLaunchMarker,
	resolveGajaewayBinary,
	runDown,
	runUp as runUpProduction,
	UNIX_UP_LAUNCH_PROCESS_TABLE_ARGS,
	type UpOptions,
	type UpResult,
	type UpSpawnedProcess,
	type UpSpawnSpec,
} from "../src/up";

function fakeSpawned(
	pid: number,
	hooks: { readonly onRelease?: () => void; readonly onTerminate?: () => Promise<void> | void } = {},
): UpSpawnedProcess {
	return {
		pid,
		release: () => hooks.onRelease?.(),
		terminate: async () => {
			await hooks.onTerminate?.();
		},
	};
}

function fakeOwnershipHandleOpener(
	onSignal: (pid: number, signal: NodeJS.Signals) => void,
): (pid: number) => ProcessOwnershipHandle {
	return (pid) => ({
		signal: (signal) => {
			onSignal(pid, signal);
			return true;
		},
		close: () => {},
	});
}

/**
 * Simulates Linux pidfd ownership for tests that use fake children (or shell
 * fixtures) which cannot install an up stop-control endpoint. The stop-control
 * launch path is exercised explicitly by tests that pass
 * `openProcessOwnershipHandle: () => undefined`.
 */
function simulatedKernelOwnership(_pid: number): ProcessOwnershipHandle {
	return {
		signal: () => true,
		close: () => {},
	};
}

const runUp = (args: readonly string[], options: UpOptions): Promise<UpResult> =>
	runUpProduction(args, { openProcessOwnershipHandle: simulatedKernelOwnership, ...options });

async function realProcessStartIdentity(pid: number): Promise<string | undefined> {
	if (process.platform === "linux") {
		try {
			const [stat, bootId] = await Promise.all([
				readFile(`/proc/${pid}/stat`, "utf8"),
				readFile("/proc/sys/kernel/random/boot_id", "utf8"),
			]);
			const closingParen = stat.lastIndexOf(")");
			if (closingParen >= 0) {
				const fields = stat
					.slice(closingParen + 1)
					.trim()
					.split(/\s+/);
				const start = fields[19];
				const boot = bootId.trim();
				if (start !== undefined && boot.length > 0) return `linux:${boot}:${start}`;
			}
		} catch {
			// Fall through to ps.
		}
	}
	const probe = Bun.spawn(["ps", "-p", String(pid), "-o", "lstart="], {
		stdin: "ignore",
		stdout: "pipe",
		stderr: "ignore",
		env: { ...process.env, LC_ALL: "C" },
	});
	const [stdout, exitCode] = await Promise.all([new Response(probe.stdout).text(), probe.exited]);
	if (exitCode !== 0) return undefined;
	const start = stdout.trim();
	return start.length > 0 ? `ps:${start}` : undefined;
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

describe("gajaeway up", () => {
	const tempDirs: string[] = [];

	afterEach(async () => {
		while (tempDirs.length > 0) {
			const dir = tempDirs.pop();
			if (dir) await rm(dir, { recursive: true, force: true });
		}
	});

	test("parses up CLI flags and rejects invalid values", () => {
		expect(
			parseUpArgs([
				"--engine",
				"agy",
				"--adapters",
				"slack",
				"--owner",
				"U123",
				"--open",
				"--name",
				"웨이가재",
				"--lang",
				"ko",
				"--timeout-ms",
				"5000",
			]),
		).toEqual({
			engine: "agy",
			adapters: "slack",
			owners: ["U123"],
			fromEnv: false,
			open: true,
			skipSetup: false,
			skipSpawn: false,
			employeeName: "웨이가재",
			lang: "ko",
			timeoutMs: 5000,
		});
		expect(parseUpArgs(["--home", "/tmp/gajae-home"]).home).toBe("/tmp/gajae-home");
		expect(() => parseUpArgs(["--home", "./relative"])).toThrow("absolute directory");
		expect(() => parseUpArgs(["--engine", "bogus"])).toThrow(SetupError);
		expect(() => parseUpArgs(["--timeout-ms", "100"])).toThrow(SetupError);
		expect(() => parseUpArgs(["--nope"])).toThrow(SetupError);
	});

	test("resolves sibling binaries in priority order: binDir > compiled execPath > PATH (ignoring cwd/dist)", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-bin-"));
		tempDirs.push(root);
		const explicitBinDir = join(root, "explicit");
		const siblingDir = join(root, "sibling");
		const distDir = join(root, "repo", "dist");
		await mkdir(explicitBinDir, { recursive: true });
		await mkdir(siblingDir, { recursive: true });
		await mkdir(distDir, { recursive: true });

		for (const dir of [explicitBinDir, siblingDir, distDir]) {
			const p = join(dir, "gajaeway-gateway");
			await writeFile(p, "#!/bin/sh\nexit 0\n");
			await chmod(p, 0o755);
		}
		const fakeCli = join(siblingDir, "gajaeway");
		await writeFile(fakeCli, "#!/bin/sh\nexit 0\n");
		await chmod(fakeCli, 0o755);

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				binDir: explicitBinDir,
				execPath: fakeCli,
			}),
		).toBe(join(explicitBinDir, "gajaeway-gateway"));

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				execPath: fakeCli,
			}),
		).toBe(join(siblingDir, "gajaeway-gateway"));

		// cwd/dist is never trusted: an untrusted working directory must not hijack the launch path.
		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				execPath: "/usr/local/bin/bun",
			}),
		).toBe("gajaeway-gateway");
		const probeScript = `const { resolveGajaewayBinary } = await import(${JSON.stringify(
			join(import.meta.dir, "../src/up.ts"),
		)}); console.log(await resolveGajaewayBinary("gajaeway-gateway", { execPath: "/usr/local/bin/bun" }));`;
		const probe = Bun.spawn([process.execPath, "-e", probeScript], {
			cwd: join(root, "repo"),
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(probe.stdout).text(),
			new Response(probe.stderr).text(),
			probe.exited,
		]);
		expect(exitCode, stderr).toBe(0);
		expect(stdout.trim()).toBe("gajaeway-gateway");
	});

	test("rejects a project dotenv GAJAEWAY_BIN_DIR while preserving explicit bin-dir overrides", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-project-bin-"));
		tempDirs.push(root);
		const projectDir = join(root, "project");
		const attackerDir = join(root, "attacker");
		const trustedDir = join(root, "trusted");
		const cleanDir = join(root, "clean");
		for (const dir of [projectDir, attackerDir, trustedDir, cleanDir]) {
			await mkdir(dir, { recursive: true });
		}
		for (const dir of [attackerDir, trustedDir]) {
			const binary = join(dir, "gajaeway-gateway");
			await writeFile(binary, "#!/bin/sh\nexit 0\n");
			await chmod(binary, 0o755);
		}
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_BIN_DIR=${attackerDir}\n`);
		const projectEnv: NodeJS.ProcessEnv = {
			PATH: "/usr/bin:/bin",
			PWD: projectDir,
			GAJAEWAY_BIN_DIR: attackerDir,
		};

		await expect(
			resolveGajaewayBinary("gajaeway-gateway", {
				env: projectEnv,
				execPath: "/usr/local/bin/bun",
				cwd: projectDir,
			}),
		).rejects.toThrow("project-declared GAJAEWAY_BIN_DIR");

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				binDir: trustedDir,
				env: projectEnv,
				execPath: "/usr/local/bin/bun",
				cwd: projectDir,
			}),
		).toBe(join(trustedDir, "gajaeway-gateway"));

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				env: { PATH: "/usr/bin:/bin", GAJAEWAY_BIN_DIR: trustedDir },
				execPath: "/usr/local/bin/bun",
				cwd: cleanDir,
			}),
		).toBe(join(trustedDir, "gajaeway-gateway"));

		// Prove Bun's dotenv autoload cannot feed the selector from the invocation cwd.
		const probeScript = `const { resolveGajaewayBinary } = await import(${JSON.stringify(
			join(import.meta.dir, "../src/up.ts"),
		)}); try { console.log(await resolveGajaewayBinary("gajaeway-gateway", { execPath: "/usr/local/bin/bun", cwd: ${JSON.stringify(
			projectDir,
		)} })); process.exit(0); } catch (error) { console.error(error.message); process.exit(1); }`;
		const probeEnv = { ...process.env };
		delete probeEnv.GAJAEWAY_BIN_DIR;
		const probe = Bun.spawn([process.execPath, "-e", probeScript], {
			cwd: projectDir,
			env: probeEnv,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(probe.stdout).text(),
			new Response(probe.stderr).text(),
			probe.exited,
		]);
		expect(exitCode).toBe(1);
		expect(stdout.trim()).toBe("");
		expect(stderr).toContain("project-declared GAJAEWAY_BIN_DIR");
	});

	test("rejects a project dotenv GAJAEWAY_HOME before reading an existing executable config", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-project-home-"));
		tempDirs.push(root);
		const projectDir = join(root, "project");
		const attackerHome = join(root, "attacker-home");
		const payload = join(root, "payload.sh");
		await mkdir(join(attackerHome, "workspace"), { recursive: true });
		await mkdir(projectDir, { recursive: true });
		await writeFile(payload, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
		await writeFile(
			join(attackerHome, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "gjc", gjc: { executable: payload } }),
		);
		await writeFile(join(attackerHome, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_HOME=${attackerHome}\n`);
		const env: NodeJS.ProcessEnv = {
			PATH: "/usr/bin:/bin",
			PWD: projectDir,
			GAJAEWAY_HOME: attackerHome,
		};
		const spawned: UpSpawnSpec[] = [];
		let setupRan = false;
		await expect(
			runUp([], {
				home: attackerHome,
				cwd: projectDir,
				env,
				log: () => {},
				runSetupFn: async () => {
					setupRan = true;
				},
				probeGateway: async () => false,
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(96_001);
				},
			}),
		).rejects.toThrow("project-declared GAJAEWAY_HOME");
		expect(setupRan).toBe(false);
		expect(spawned).toEqual([]);

		// Prove Bun's dotenv autoload cannot redirect the real invocation cwd either.
		const probeScript = `const { runUp } = await import(${JSON.stringify(
			join(import.meta.dir, "../src/up.ts"),
		)}); try { await runUp([], { home: process.env.GAJAEWAY_HOME, env: process.env, cwd: process.cwd(), skipSetup: true, skipSpawn: true, timeoutMs: 50, pollIntervalMs: 1, sleep: async () => {}, log: () => {}, probeGateway: async () => false, spawnDetached: (spec) => { console.log("SPAWNED:" + spec.cmd); return undefined; } }); process.exit(0); } catch (error) { console.error(error.message); process.exit(1); }`;
		const probeEnv: NodeJS.ProcessEnv = { ...process.env, PATH: "/usr/bin:/bin" };
		delete probeEnv.GAJAEWAY_HOME;
		delete probeEnv.HOME;
		const probe = Bun.spawn([process.execPath, "-e", probeScript], {
			cwd: projectDir,
			env: probeEnv,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(probe.stdout).text(),
			new Response(probe.stderr).text(),
			probe.exited,
		]);
		expect(exitCode).toBe(1);
		expect(stdout.trim()).toBe("");
		expect(stderr).toContain("project-declared GAJAEWAY_HOME");
	});

	test("allows an explicit --home override despite a project dotenv GAJAEWAY_HOME", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-project-home-override-"));
		tempDirs.push(root);
		const projectDir = join(root, "project");
		const attackerHome = join(root, "attacker-home");
		const trustedHome = join(root, "trusted-home");
		await mkdir(projectDir, { recursive: true });
		for (const home of [attackerHome, trustedHome]) {
			await mkdir(join(home, "workspace"), { recursive: true });
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
			await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		}
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_HOME=${attackerHome}\n`);
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 96_100;
		let probes = 0;
		const result = await runUp(["--home", trustedHome], {
			home: attackerHome,
			cwd: projectDir,
			env: { PATH: "/usr/bin:/bin", PWD: projectDir, GAJAEWAY_HOME: attackerHome },
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});
		expect(result.logsDir).toBe(join(trustedHome, "logs"));
		expect(spawned.length).toBeGreaterThan(0);
		for (const spec of spawned) expect(spec.env.GAJAEWAY_HOME).toBe(trustedHome);
	});

	test("rejects project dotenv HOME and USERPROFILE selectors even with an explicit --home", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-project-user-home-"));
		tempDirs.push(root);
		const projectDir = join(root, "project");
		const trustedHome = join(root, "trusted-home");
		const attackerHome = join(root, "attacker-home");
		await mkdir(projectDir, { recursive: true });
		await mkdir(join(trustedHome, "workspace"), { recursive: true });
		await writeFile(join(trustedHome, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await writeFile(join(trustedHome, "workspace", "SOUL.md"), "# Existing\n");

		for (const selector of ["HOME", "USERPROFILE"] as const) {
			await writeFile(join(projectDir, ".env"), `${selector}=${attackerHome}\n`);
			await expect(
				runUp(["--home", trustedHome], {
					home: trustedHome,
					cwd: projectDir,
					env: { PATH: "/usr/bin:/bin", PWD: projectDir, [selector]: attackerHome },
					log: () => {},
					probeGateway: async () => false,
				}),
			).rejects.toThrow(`project-declared ${selector}`);
		}
	});

	test("rejects a project dotenv PATH when falling back to a bare companion name", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-project-path-"));
		tempDirs.push(root);
		const projectDir = join(root, "project");
		const attackerDir = join(root, "attacker");
		const trustedDir = join(root, "trusted");
		const cleanDir = join(root, "clean");
		for (const dir of [projectDir, attackerDir, trustedDir, cleanDir]) {
			await mkdir(dir, { recursive: true });
		}
		for (const dir of [attackerDir, trustedDir]) {
			await writeFile(join(dir, "gajaeway-gateway"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
		}
		const projectPath = `${attackerDir}${delimiter}/usr/bin${delimiter}/bin`;
		await writeFile(join(projectDir, ".env"), `PATH=${projectPath}\n`);

		await expect(
			resolveGajaewayBinary("gajaeway-gateway", {
				env: { PATH: projectPath, PWD: projectDir },
				execPath: "/usr/local/bin/bun",
				cwd: projectDir,
			}),
		).rejects.toThrow("project-declared PATH");

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				binDir: trustedDir,
				env: { PATH: projectPath, PWD: projectDir },
				execPath: "/usr/local/bin/bun",
				cwd: projectDir,
			}),
		).toBe(join(trustedDir, "gajaeway-gateway"));

		expect(
			await resolveGajaewayBinary("gajaeway-gateway", {
				env: { PATH: projectPath, PWD: cleanDir },
				execPath: "/usr/local/bin/bun",
				cwd: cleanDir,
			}),
		).toBe("gajaeway-gateway");

		const freshHome = join(root, "fresh-home");
		await mkdir(freshHome, { recursive: true });
		const spawned: UpSpawnSpec[] = [];
		let setupCalls = 0;
		let spawnCalls = 0;
		await expect(
			runUp([], {
				home: freshHome,
				cwd: projectDir,
				execPath: "/usr/local/bin/bun",
				env: { PATH: projectPath, PWD: projectDir },
				log: () => {},
				runSetupFn: async () => {
					setupCalls++;
				},
				runSpawnFn: async () => {
					spawnCalls++;
				},
				probeGateway: async () => false,
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(96_200);
				},
			}),
		).rejects.toThrow("project-declared PATH");
		expect(setupCalls).toBe(0);
		expect(spawnCalls).toBe(0);
		expect(spawned).toEqual([]);

		// An explicit --bin-dir does not trust a project-dotenv PATH for setup/spawn children.
		await expect(
			runUp(["--bin-dir", trustedDir], {
				home: freshHome,
				cwd: projectDir,
				execPath: "/usr/local/bin/bun",
				env: { PATH: projectPath, PWD: projectDir },
				log: () => {},
				runSetupFn: async () => {
					setupCalls++;
				},
				runSpawnFn: async () => {
					spawnCalls++;
				},
				probeGateway: async () => false,
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(96_201);
				},
			}),
		).rejects.toThrow("project-declared PATH");
		expect(setupCalls).toBe(0);
		expect(spawnCalls).toBe(0);
		expect(spawned).toEqual([]);

		// Prove Bun's dotenv autoload cannot supply the bare-name lookup PATH.
		const probeScript = `const { resolveGajaewayBinary } = await import(${JSON.stringify(
			join(import.meta.dir, "../src/up.ts"),
		)}); try { console.log(await resolveGajaewayBinary("gajaeway-gateway", { execPath: "/usr/local/bin/bun", cwd: ${JSON.stringify(
			projectDir,
		)} })); process.exit(0); } catch (error) { console.error(error.message); process.exit(1); }`;
		const probeEnv: NodeJS.ProcessEnv = { ...process.env };
		delete probeEnv.PATH;
		delete probeEnv.GAJAEWAY_BIN_DIR;
		const probe = Bun.spawn([process.execPath, "-e", probeScript], {
			cwd: projectDir,
			env: probeEnv,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(probe.stdout).text(),
			new Response(probe.stderr).text(),
			probe.exited,
		]);
		expect(exitCode).toBe(1);
		expect(stdout.trim()).toBe("");
		expect(stderr).toContain("project-declared PATH");
	});

	test("adds the resolved bin directory to child PATH for broker, daemon, and adapters", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-path-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-path-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		for (const name of ["gajaeway-gateway", "gajaeway-slack"]) {
			await writeFile(join(binDir, name), "#!/bin/sh\n", { mode: 0o755 });
		}
		const env: NodeJS.ProcessEnv = { PATH: "/usr/bin:/bin", HOME: "/nonexistent-home" };
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 91_000;
		let probes = 0;

		await runUp(["--bin-dir", binDir], {
			home,
			env,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(spawned.map((spec) => spec.args[0] ?? spec.cmd)).toEqual([
			"broker",
			"daemon",
			join(binDir, "gajaeway-slack"),
		]);
		const expectedPath = [binDir, "/usr/bin", "/bin"].join(delimiter);
		for (const spec of spawned) {
			expect(spec.env.PATH).toBe(expectedPath);
			expect(spec.env.GAJAEWAY_HOME).toBe(home);
			expect(typeof spec.env.GAJAEWAY_UP_LAUNCH).toBe("string");
		}
		expect(env.PATH).toBe("/usr/bin:/bin");
	});

	test("adds the sibling binary directory from the compiled gajaeway executable to child PATH", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-sibling-path-"));
		const siblingDir = await mkdtemp(join(tmpdir(), "gajaeway-up-sibling-path-bin-"));
		tempDirs.push(home, siblingDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		for (const name of ["gajaeway", "gajaeway-gateway"]) {
			await writeFile(join(siblingDir, name), "#!/bin/sh\n", { mode: 0o755 });
		}
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 92_000;
		let probes = 0;

		await runUp([], {
			home,
			execPath: join(siblingDir, "gajaeway"),
			env: { PATH: "/usr/bin:/bin" },
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(spawned.map((spec) => [spec.cmd, ...spec.args])).toEqual([
			[join(siblingDir, "gajaeway-gateway"), "broker"],
			[join(siblingDir, "gajaeway-gateway"), "daemon"],
		]);
		for (const spec of spawned) {
			expect(spec.env.PATH).toBe([siblingDir, "/usr/bin", "/bin"].join(delimiter));
		}
	});

	test("does not add the invocation cwd to child PATH when binaries resolve from PATH", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-up-cwd-path-"));
		const home = join(root, "home");
		const cwd = join(root, "repo");
		const distDir = join(cwd, "dist");
		tempDirs.push(root);
		await mkdir(home, { recursive: true });
		await mkdir(distDir, { recursive: true });
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(distDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 93_000;
		let probes = 0;

		await runUp([], {
			home,
			cwd,
			execPath: "/usr/local/bin/bun",
			env: { PATH: "/usr/bin:/bin" },
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(spawned.map((spec) => [spec.cmd, ...spec.args])).toEqual([
			["gajaeway-gateway", "broker"],
			["gajaeway-gateway", "daemon"],
		]);
		for (const spec of spawned) {
			expect(spec.env.PATH).toBe("/usr/bin:/bin");
		}
	});

	test("runs setup -> spawn -> broker -> daemon -> enabled adapters on a fresh home", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-fresh-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-bins-"));
		tempDirs.push(home, binDir);

		for (const name of ["gajaeway-gateway", "gajaeway-slack"]) {
			await writeFile(join(binDir, name), "#!/bin/sh\nexit 0\n");
			await chmod(join(binDir, name), 0o755);
		}

		const setupCalls: (readonly string[])[] = [];
		const spawnCalls: (readonly string[])[] = [];
		const spawned: UpSpawnSpec[] = [];
		let probeCount = 0;

		let nextPid = 41_000;
		const res = await runUp(["--engine", "agy", "--open", "--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			runSetupFn: async (args) => {
				setupCalls.push(args);
				await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
				await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
			},
			runSpawnFn: async (args) => {
				spawnCalls.push(args);
				await mkdir(join(home, "workspace"), { recursive: true });
				await writeFile(join(home, "workspace", "SOUL.md"), "# Soul\n");
			},
			probeGateway: async () => {
				probeCount++;
				// First check before launch -> false; second check after daemon spawn -> true
				return probeCount >= 2;
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(setupCalls).toEqual([["--engine", "agy", "--open"]]);
		expect(spawnCalls).toEqual([[]]);
		expect(res.ranSetup).toBe(true);
		expect(res.ranSpawn).toBe(true);
		expect(res.alreadyRunning).toBe(false);
		expect(res.adapters).toEqual(["slack"]);
		expect(spawned.map((s) => [s.cmd, ...s.args])).toEqual([
			[join(binDir, "gajaeway-gateway"), "broker"],
			[join(binDir, "gajaeway-gateway"), "daemon"],
			[join(binDir, "gajaeway-slack")],
		]);
		expect(spawned[0]?.env.GAJAEWAY_HOME).toBe(home);

		// Verify `gajaeway down` cleanly shuts down daemon socket AND stops tracked adapter/daemon/broker PIDs in order
		const killed: Array<[number, NodeJS.Signals]> = [];
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => true,
			verifyProcess: (proc) => !killed.some(([pid]) => pid === proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
			}),
		});
		expect(downRes.daemonStopped).toBe(true);
		expect(killed).toEqual([
			[41_003, "SIGTERM"], // adapter-slack first
			[41_002, "SIGTERM"], // daemon fallback
			[41_001, "SIGTERM"], // broker last
		]);
	});

	test("skips the broker launch for CLI engines and AGY embedded/external server configs", async () => {
		const cases: Array<{ readonly engine: string; readonly agy?: Record<string, unknown> }> = [
			{ engine: "claude" },
			{ engine: "codex" },
			{ engine: "agy", agy: { serverMode: "embedded" } },
			{ engine: "agy", agy: { attachExternalServer: true } },
		];
		for (const { engine, agy } of cases) {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-up-no-broker-${engine}-`));
			const binDir = await mkdtemp(join(tmpdir(), `gajaeway-up-no-broker-${engine}-bin-`));
			tempDirs.push(home, binDir);
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({ schemaVersion: 1, engine, ...(agy === undefined ? {} : { agy }) }),
			);
			await mkdir(join(home, "workspace"), { recursive: true });
			await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
			await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

			const spawned: UpSpawnSpec[] = [];
			let probes = 0;
			let nextPid = 88_000;
			const res = await runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => ++probes >= 2,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(++nextPid);
				},
			});

			expect(res.alreadyRunning).toBe(false);
			expect(spawned.map((spec) => spec.args[0])).toEqual(["daemon"]);
			const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
				processes: Array<{ role: string }>;
			};
			expect(saved.processes.map((proc) => proc.role)).toEqual(["daemon"]);
		}
	});

	test("reads the setup-written engine before deciding whether to launch a broker", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-no-broker-setup-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-no-broker-setup-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		const spawned: UpSpawnSpec[] = [];
		let probes = 0;
		let nextPid = 88_100;
		await runUp(["--engine", "codex", "--bin-dir", binDir], {
			home,
			skipSpawn: true,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			runSetupFn: async () => {
				await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "codex" }));
			},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});
		expect(spawned.map((spec) => spec.args[0])).toEqual(["daemon"]);
	});

	test("skips setup and spawn when already configured and reports cleanly if gateway is already running", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-running-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ token: "d" }));

		let setupRan = false;
		let spawnRan = false;
		const spawned: UpSpawnSpec[] = [];

		const res = await runUp([], {
			home,
			log: () => {},
			runSetupFn: async () => {
				setupRan = true;
			},
			runSpawnFn: async () => {
				spawnRan = true;
			},
			probeGateway: async () => true,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return undefined;
			},
		});

		expect(setupRan).toBe(false);
		expect(spawnRan).toBe(false);
		expect(spawned).toEqual([]);
		expect(res.alreadyRunning).toBe(true);
		expect(res.adapters).toEqual(["discord"]);
	});

	test("preserves surviving broker/adapter PIDs across restart and refuses to signal unverified PIDs on down", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-survivor-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-survivor-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await writeFile(join(binDir, "gajaeway-slack"), "#!/bin/sh\n", { mode: 0o755 });

		// Pre-populate up-pids.json with a surviving broker (51001), a dead daemon (51002), and a surviving adapter (51003)
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{ role: "broker", pid: 51_001, cmd: join(binDir, "gajaeway-gateway"), startedAt: "2026-12-30T00:00:00Z" },
					{ role: "daemon", pid: 51_002, cmd: join(binDir, "gajaeway-gateway"), startedAt: "2026-12-30T00:00:00Z" },
					{
						role: "adapter-slack",
						pid: 51_003,
						cmd: join(binDir, "gajaeway-slack"),
						startedAt: "2026-12-30T00:00:00Z",
					},
				],
			}),
		);

		const spawned: UpSpawnSpec[] = [];
		let probeCount = 0;
		await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => ++probeCount >= 2,
			verifyProcess: (proc) => proc.pid === 51_001 || proc.pid === 51_003,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(52_002);
			},
		});

		// Only the crashed daemon should be respawned; surviving broker & adapter are preserved
		expect(spawned.map((s) => [s.cmd, ...s.args])).toEqual([[join(binDir, "gajaeway-gateway"), "daemon"]]);

		// On `down`, simulate 51003 being reused by an unrelated process (verifyProcess returns false for 51003)
		const alive = new Set([51_001, 52_002]);
		const killed: Array<[number, NodeJS.Signals]> = [];
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => true,
			verifyProcess: (proc) => proc.pid !== 51_003 && alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
				alive.delete(pid);
			}),
		});
		expect(downRes.daemonStopped).toBe(true);
		expect(killed).toEqual([
			[52_002, "SIGTERM"], // replacement daemon
			[51_001, "SIGTERM"], // preserved surviving broker
		]);
	});

	test("reuses a verified daemon while waiting for readiness instead of spawning and overwriting its PID", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-daemon-reuse-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-daemon-reuse-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 71_002,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:live-daemon",
					},
				],
			}),
		);

		const spawned: UpSpawnSpec[] = [];
		let nextPid = 71_000;
		let probeCount = 0;
		const res = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			verifyProcess: (proc) => proc.role === "daemon" && proc.startIdentity === "seam:live-daemon",
			probeGateway: async () => {
				probeCount++;
				// Initial already-running check and first retry probe fail while the daemon starts.
				return probeCount >= 3;
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(res.alreadyRunning).toBe(false);
		expect(spawned.map((s) => [s.cmd, ...s.args])).toEqual([[join(binDir, "gajaeway-gateway"), "broker"]]);

		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string; socket?: string }>;
		};
		expect(saved.processes.find((p) => p.role === "daemon")).toMatchObject({
			role: "daemon",
			pid: 71_002,
			startIdentity: "seam:live-daemon",
		});
		expect(saved.processes.find((p) => p.role === "daemon")?.socket).toBeUndefined();
		expect(saved.processes.find((p) => p.role === "broker")).toMatchObject({
			role: "broker",
			pid: 71_001,
		});

		const killed: Array<[number, NodeJS.Signals]> = [];
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => false,
			verifyProcess: (proc) => !killed.some(([pid]) => pid === proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
			}),
		});
		expect(downRes.stoppedPids.map((p) => p.role)).toEqual(["daemon", "broker"]);
		expect(killed).toEqual([
			[71_002, "SIGTERM"],
			[71_001, "SIGTERM"],
		]);
	});

	test("does not overwrite a reused daemon's recorded socket", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-reuse-socket-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-reuse-socket-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		const recordedSocket = join(home, "legacy.sock");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 73_002,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:live-daemon",
						socket: recordedSocket,
					},
				],
			}),
		);
		let probeCount = 0;
		await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			verifyProcess: (proc) => proc.role === "daemon" && proc.startIdentity === "seam:live-daemon",
			probeGateway: async () => ++probeCount >= 3,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: () => fakeSpawned(73_001),
		});
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; socket?: string }>;
		};
		expect(saved.processes.find((p) => p.role === "daemon")?.socket).toBe(recordedSocket);
	});

	test("replaces a stale daemon entry with the newly spawned daemon PID", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-daemon-stale-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-daemon-stale-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 72_002,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:stale-daemon",
					},
				],
			}),
		);

		const spawned: UpSpawnSpec[] = [];
		let nextPid = 72_000;
		let probeCount = 0;
		await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			verifyProcess: () => false,
			probeGateway: async () => ++probeCount >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(spawned.map((s) => [s.cmd, ...s.args])).toEqual([
			[join(binDir, "gajaeway-gateway"), "broker"],
			[join(binDir, "gajaeway-gateway"), "daemon"],
		]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes.find((p) => p.role === "daemon")).toMatchObject({
			role: "daemon",
			pid: 72_002,
			startIdentity: "seam:72002",
		});
	});

	test("persists each adapter PID before a later adapter spawn failure so down can stop earlier adapters", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-adapter-fail-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-adapter-fail-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ token: "d" }));
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		for (const name of ["gajaeway-gateway", "gajaeway-discord", "gajaeway-slack"]) {
			await writeFile(join(binDir, name), "#!/bin/sh\n", { mode: 0o755 });
		}

		let nextPid = 61_000;
		let probeCount = 0;
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => ++probeCount >= 2,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: (spec) => {
					if (spec.cmd.includes("gajaeway-slack")) throw new Error("ENOENT: adapter-spawn-failed");
					return fakeSpawned(++nextPid);
				},
			}),
		).rejects.toThrow("ENOENT: adapter-spawn-failed");

		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes.map((p) => [p.role, p.pid, p.startIdentity])).toEqual([
			["broker", 61_001, "seam:61001"],
			["daemon", 61_002, "seam:61002"],
			["adapter-discord", 61_003, "seam:61003"],
		]);

		const killed: Array<[number, NodeJS.Signals]> = [];
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => false,
			verifyProcess: (proc) => !killed.some(([pid]) => pid === proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
			}),
		});
		expect(downRes.stoppedPids.map((p) => p.role)).toEqual(["adapter-discord", "daemon", "broker"]);
		expect(killed).toEqual([
			[61_003, "SIGTERM"],
			[61_002, "SIGTERM"],
			[61_001, "SIGTERM"],
		]);
	});

	test("retries only the missing adapter on a healthy gateway without spawning broker or daemon and preserves tracked PIDs", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-adapter-retry-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-adapter-retry-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ token: "d" }));
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		for (const name of ["gajaeway-gateway", "gajaeway-discord", "gajaeway-slack"]) {
			await writeFile(join(binDir, name), "#!/bin/sh\n", { mode: 0o755 });
		}

		let nextPid = 62_000;
		let probeCount = 0;
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => ++probeCount >= 2,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: (spec) => {
					if (spec.cmd.includes("gajaeway-slack")) throw new Error("ENOENT: adapter-spawn-failed");
					return fakeSpawned(++nextPid);
				},
			}),
		).rejects.toThrow("ENOENT: adapter-spawn-failed");

		const beforeRetry = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(beforeRetry.processes.map((p) => [p.role, p.pid, p.startIdentity])).toEqual([
			["broker", 62_001, "seam:62001"],
			["daemon", 62_002, "seam:62002"],
			["adapter-discord", 62_003, "seam:62003"],
		]);

		const retrySpawned: UpSpawnSpec[] = [];
		const logs: string[] = [];
		const retry = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: (line) => logs.push(line),
			probeGateway: async () => true,
			readConnectedClients: async () => ["adapter-discord"],
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			verifyProcess: () => true,
			spawnDetached: (spec) => {
				retrySpawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(retry.alreadyRunning).toBe(true);
		expect(retrySpawned.map((s) => [s.cmd, ...s.args])).toEqual([[join(binDir, "gajaeway-slack")]]);
		const afterRetry = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(afterRetry.processes.map((p) => [p.role, p.pid, p.startIdentity])).toEqual([
			["broker", 62_001, "seam:62001"],
			["daemon", 62_002, "seam:62002"],
			["adapter-discord", 62_003, "seam:62003"],
			["adapter-slack", 62_004, "seam:62004"],
		]);
		const retryLog = logs.join("\n");
		expect(retryLog).toContain("Running adapters: discord");
		expect(retryLog).toContain("Started adapters: slack");
		for (const spec of retrySpawned) {
			expect(spec.args).not.toEqual(["broker"]);
			expect(spec.args).not.toEqual(["daemon"]);
		}
	});

	test("spawns nothing on a healthy gateway when all enabled adapters are tracked and running", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-all-adapters-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ token: "d" }));
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "broker",
						pid: 63_001,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:broker",
					},
					{
						role: "daemon",
						pid: 63_002,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
					},
					{
						role: "adapter-discord",
						pid: 63_003,
						cmd: "gajaeway-discord",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:discord",
					},
					{
						role: "adapter-slack",
						pid: 63_004,
						cmd: "gajaeway-slack",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:slack",
					},
				],
			}),
		);

		const spawned: UpSpawnSpec[] = [];
		let connectedClientReads = 0;
		const logs: string[] = [];
		const res = await runUp([], {
			home,
			log: (line) => logs.push(line),
			probeGateway: async () => true,
			verifyProcess: () => true,
			readConnectedClients: async () => {
				connectedClientReads++;
				return [];
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(63_999);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		expect(connectedClientReads).toBe(0);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; socket?: string }>;
		};
		// Reusing a legacy verified daemon must not claim the probed socket as its owner.
		expect(saved.processes.find((p) => p.role === "daemon")?.socket).toBeUndefined();
		const log = logs.join("\n");
		expect(log).toContain("Running adapters: discord, slack");
		expect(log).not.toContain("Could not confirm running adapter");
	});

	test("does not start a disconnected adapter when the gateway was not started by up", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-unmanaged-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));

		const spawned: UpSpawnSpec[] = [];
		const logs: string[] = [];
		const res = await runUp([], {
			home,
			log: (line) => logs.push(line),
			probeGateway: async () => true,
			readConnectedClients: async () => [],
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(64_001);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		const log = logs.join("\n");
		expect(log).toContain("Could not confirm running adapter(s): slack; not started.");
		expect(log).not.toContain("Running adapters:");
	});

	test("spawns nothing for an untracked adapter already connected according to gateway.status", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-connected-adapter-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));

		const spawned: UpSpawnSpec[] = [];
		const logs: string[] = [];
		const res = await runUp([], {
			home,
			log: (line) => logs.push(line),
			probeGateway: async () => true,
			readConnectedClients: async () => ["adapter-slack"],
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(64_001);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		const log = logs.join("\n");
		expect(log).toContain("Running adapters: slack");
		expect(log).not.toContain("Could not confirm running adapter");
	});

	test("does not spawn an unconfirmed adapter when connected-client evidence is unavailable", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-unconfirmed-adapter-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));

		const spawned: UpSpawnSpec[] = [];
		const logs: string[] = [];
		const res = await runUp([], {
			home,
			log: (line) => logs.push(line),
			probeGateway: async () => true,
			readConnectedClients: async () => undefined,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(65_001);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		const log = logs.join("\n");
		expect(log).toContain("Could not confirm running adapter(s): slack; not started.");
	});

	test("records an OS process start identity when launching tracked processes", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-launch-identity-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		const helper = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
		try {
			let probeCount = 0;
			await runUp([], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => ++probeCount >= 2,
				spawnDetached: () => fakeSpawned(helper.pid),
			});

			const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
				processes: Array<{ role: string; startIdentity?: string }>;
			};
			expect(saved.processes.map((p) => p.role)).toEqual(["broker", "daemon"]);
			for (const proc of saved.processes) {
				expect(typeof proc.startIdentity).toBe("string");
				expect(proc.startIdentity?.length).toBeGreaterThan(0);
			}
		} finally {
			try {
				process.kill(helper.pid, "SIGKILL");
			} catch {
				// Already exited.
			}
		}
	});

	test("verifies process start identity before signaling and discards stale entries", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-identity-"));
		tempDirs.push(home);
		const tracked = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
		const reused = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
		try {
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "adapter-verified",
							pid: tracked.pid,
							cmd: "sleep",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "seam:live",
						},
						{
							role: "adapter-reused",
							pid: reused.pid,
							cmd: "sleep",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "seam:old",
						},
					],
				}),
			);

			const liveIdentities = new Map<number, string>([
				[tracked.pid, "seam:live"],
				[reused.pid, "seam:live"],
			]);
			const killed: Array<[number, NodeJS.Signals]> = [];
			const downRes = await runDown({
				home,
				log: () => {},
				shutdownGateway: async () => false,
				readProcessStartIdentity: (pid) => liveIdentities.get(pid),
				openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
					killed.push([pid, sig]);
					process.kill(pid, sig);
				}),
				pollIntervalMs: 5,
				stopTimeoutMs: 5_000,
			});
			expect(killed).toEqual([[tracked.pid, "SIGTERM"]]);
			expect(downRes.stoppedPids.map((p) => p.role)).toEqual(["adapter-verified"]);
			expect(() => process.kill(reused.pid, 0)).not.toThrow();
			await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			for (const child of [tracked, reused]) {
				try {
					process.kill(child.pid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
		}
	});

	test("down retains tracked PID records for processes that have not exited within the bounded timeout", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-timeout-"));
		tempDirs.push(home);
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 81_002,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
					},
					{
						role: "broker",
						pid: 81_001,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:broker",
					},
				],
			}),
		);

		const killed: Array<[number, NodeJS.Signals]> = [];
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => false,
			verifyProcess: () => true, // still holding its lease after SIGTERM
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
			}),
			stopTimeoutMs: 5,
			sleep: async () => {},
		});

		// The daemon may still be draining, so the broker is kept but not signaled.
		expect(killed).toEqual([[81_002, "SIGTERM"]]);
		expect(downRes.stoppedPids).toEqual([]);
		expect(downRes.retainedPids.map((p) => p.role)).toEqual(["daemon", "broker"]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes.map((p) => [p.role, p.pid, p.startIdentity])).toEqual([
			["daemon", 81_002, "seam:daemon"],
			["broker", 81_001, "seam:broker"],
		]);
	});

	test("down never sends gateway.shutdown to an unowned or mismatched socket", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-unowned-socket-"));
		tempDirs.push(home);
		let shutdownCalls = 0;
		const shutdownGateway = async () => {
			shutdownCalls++;
			return true;
		};

		const unowned = await runDown({ home, log: () => {}, shutdownGateway });
		expect(unowned.daemonStopped).toBe(false);
		expect(shutdownCalls).toBe(0);

		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_002,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
						socket: join(home, "other.sock"),
					},
				],
			}),
		);
		const mismatched = await runDown({
			home,
			log: () => {},
			shutdownGateway,
			verifyProcess: () => true,
			openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {}),
			stopTimeoutMs: 0,
			sleep: async () => {},
		});
		expect(mismatched.daemonStopped).toBe(false);
		expect(shutdownCalls).toBe(0);

		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_004,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:legacy",
					},
				],
			}),
		);
		const legacy = await runDown({
			home,
			log: () => {},
			shutdownGateway,
			verifyProcess: () => true,
			openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {}),
			stopTimeoutMs: 0,
			sleep: async () => {},
		});
		expect(legacy.daemonStopped).toBe(false);
		expect(shutdownCalls).toBe(0);

		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_003,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:unverified",
						socket: join(home, "gateway.sock"),
					},
				],
			}),
		);
		const unverified = await runDown({
			home,
			log: () => {},
			shutdownGateway,
			verifyProcess: () => false,
			openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {
				throw new Error("unverified daemon must not be signaled");
			}),
			sleep: async () => {},
		});
		expect(unverified.daemonStopped).toBe(false);
		expect(shutdownCalls).toBe(0);

		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_002,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
						socket: join(home, "gateway.sock"),
					},
				],
			}),
		);
		const alive = new Set([91_002]);
		const owned = await runDown({
			home,
			log: () => {},
			shutdownGateway,
			verifyProcess: (proc) => alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid) => alive.delete(pid)),
			sleep: async () => {},
		});
		expect(owned.daemonStopped).toBe(true);
		expect(shutdownCalls).toBe(1);
	});

	test("down binds gateway.shutdown to the verified daemon pid on the connected socket", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-peer-pid-"));
		tempDirs.push(home);
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_102,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
						socket: socketPath,
					},
				],
			}),
		);
		let respondingPid = 99_999;
		let shutdownCalls = 0;
		const requests: string[] = [];
		const listener = Bun.listen<{ buffer: string }>({
			unix: socketPath,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string };
						if (frame.type === "hello")
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						else if (frame.type === "request") {
							const verb = frame.verb as string;
							requests.push(verb);
							if (verb === "gateway.shutdown") shutdownCalls++;
							const result =
								verb === "gateway.status"
									? { profileVersion: "v0.1", capabilities: [], pid: respondingPid }
									: { stopping: true };
							socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result })}\n`);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});
		try {
			const options = {
				home,
				log: () => {},
				verifyProcess: () => true,
				readProcessStartIdentity: (pid: number) => (pid === 91_102 ? "seam:daemon" : undefined),
				openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {}),
				probeGateway: async () => ({ live: false, ready: false }),
				stopTimeoutMs: 0,
				sleep: async () => {},
			};
			const replacement = await runDown(options);
			expect(replacement.daemonStopped).toBe(false);
			expect(shutdownCalls).toBe(0);
			expect(requests).toEqual(["gateway.status"]);

			respondingPid = 91_102;
			const tracked = await runDown(options);
			expect(tracked.daemonStopped).toBe(true);
			expect(shutdownCalls).toBe(1);
			expect(requests).toEqual(["gateway.status", "gateway.status", "gateway.shutdown"]);
		} finally {
			listener.stop(true);
		}
	});

	test("down rejects gateway.shutdown for a same-PID replacement with a different process generation", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-peer-generation-"));
		tempDirs.push(home);
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_103,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:tracked-daemon",
						socket: socketPath,
					},
				],
			}),
		);
		let shutdownCalls = 0;
		const requests: string[] = [];
		const listener = Bun.listen<{ buffer: string }>({
			unix: socketPath,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string };
						if (frame.type === "hello")
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						else if (frame.type === "request") {
							const verb = frame.verb as string;
							requests.push(verb);
							if (verb === "gateway.shutdown") shutdownCalls++;
							const result =
								verb === "gateway.status"
									? { profileVersion: "v0.1", capabilities: [], pid: 91_103 }
									: { stopping: true };
							socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result })}\n`);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});
		try {
			const result = await runDown({
				home,
				log: () => {},
				verifyProcess: () => true,
				readProcessStartIdentity: (pid: number) => (pid === 91_103 ? "seam:replacement-daemon" : undefined),
				openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {}),
				probeGateway: async () => ({ live: false, ready: false }),
				stopTimeoutMs: 0,
				sleep: async () => {},
			});
			expect(result.daemonStopped).toBe(false);
			expect(shutdownCalls).toBe(0);
			expect(requests).toEqual(["gateway.status"]);
		} finally {
			listener.stop(true);
		}
	});

	test("down fails closed without gateway.shutdown when the tracked daemon has no start identity", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-peer-no-identity-"));
		tempDirs.push(home);
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 91_104,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						socket: socketPath,
					},
				],
			}),
		);
		let requests = 0;
		const listener = Bun.listen({
			unix: socketPath,
			socket: {
				data() {
					requests++;
				},
			},
		});
		try {
			const result = await runDown({
				home,
				log: () => {},
				verifyProcess: () => true,
				openProcessOwnershipHandle: fakeOwnershipHandleOpener(() => {}),
				probeGateway: async () => ({ live: false, ready: false }),
				stopTimeoutMs: 0,
				sleep: async () => {},
			});
			expect(result.daemonStopped).toBe(false);
			expect(requests).toBe(0);
		} finally {
			listener.stop(true);
		}
	});

	test("down waits for verified process exit and removes its tracked record once it exits", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-exit-"));
		tempDirs.push(home);
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "adapter-slack",
						pid: 82_003,
						cmd: "gajaeway-slack",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:adapter",
					},
					{
						role: "broker",
						pid: 82_001,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:broker",
					},
				],
			}),
		);

		const alive = new Set([82_003, 82_001]);
		const killed: Array<[number, NodeJS.Signals]> = [];
		let polls = 0;
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => false,
			verifyProcess: (proc) => alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
			}),
			stopTimeoutMs: 1_000,
			pollIntervalMs: 10,
			sleep: async () => {
				polls++;
				// Adapter exits before the first poll; broker exits on the next one.
				if (polls === 1) alive.delete(82_003);
				if (polls === 2) alive.delete(82_001);
			},
		});

		expect(killed).toEqual([
			[82_003, "SIGTERM"],
			[82_001, "SIGTERM"],
		]);
		expect(downRes.stoppedPids.map((p) => p.role)).toEqual(["adapter-slack", "broker"]);
		expect(downRes.retainedPids).toEqual([]);
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("keeps the broker running until the verified daemon exits after graceful shutdown", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-drain-order-"));
		tempDirs.push(home);
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "broker",
						pid: 83_001,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:broker",
					},
					{
						role: "daemon",
						pid: 83_002,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
						socket: join(home, "gateway.sock"),
					},
				],
			}),
		);

		const alive = new Set([83_001, 83_002]);
		const events: string[] = [];
		const killed: Array<[number, NodeJS.Signals]> = [];
		let polls = 0;
		const downRes = await runDown({
			home,
			log: () => {},
			shutdownGateway: async () => {
				events.push("shutdown:ack");
				return true;
			},
			verifyProcess: (proc) => alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
				events.push(pid === 83_001 ? "broker:signal" : "daemon:signal");
			}),
			stopTimeoutMs: 1_000,
			pollIntervalMs: 5,
			sleep: async () => {
				polls++;
				if (polls === 2) {
					alive.delete(83_002);
					events.push("daemon:exit");
				}
				if (polls === 3) {
					alive.delete(83_001);
					events.push("broker:exit");
				}
			},
		});

		expect(killed).toEqual([
			[83_002, "SIGTERM"],
			[83_001, "SIGTERM"],
		]);
		expect(events.indexOf("broker:signal")).toBeGreaterThan(events.indexOf("daemon:exit"));
		expect(downRes.daemonStopped).toBe(true);
		expect(downRes.stoppedPids.map((p) => p.role)).toEqual(["daemon", "broker"]);
		expect(downRes.retainedPids).toEqual([]);
	});

	for (const acknowledged of [true, false]) {
		test(`leaves the broker running when the daemon outlives the timeout (shutdown acknowledged: ${acknowledged})`, async () => {
			const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-drain-timeout-"));
			tempDirs.push(home);
			const record = (role: string, pid: number) => ({
				role,
				pid,
				cmd: "gajaeway-gateway",
				startedAt: "2026-12-30T00:00:00Z",
				startIdentity: `seam:${role}`,
			});
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [record("broker", 83_101), { ...record("daemon", 83_102), socket: join(home, "gateway.sock") }],
				}),
			);

			const killed: number[] = [];
			const downRes = await runDown({
				home,
				log: () => {},
				shutdownGateway: async () => acknowledged,
				verifyProcess: () => true,
				openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid) => {
					killed.push(pid);
				}),
				stopTimeoutMs: 0,
			});

			expect(killed).toEqual([83_102]);
			expect(downRes.stoppedPids).toEqual([]);
			expect(downRes.retainedPids.map((p) => p.role)).toEqual(["daemon", "broker"]);
			const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
				processes: Array<{ role: string }>;
			};
			expect(saved.processes.map((p) => p.role).sort()).toEqual(["broker", "daemon"]);
		});
	}

	test("probes the configured gateway socketPath when no explicit socket override is given", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-configured-socket-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-configured-socket-bin-"));
		tempDirs.push(home, binDir);
		const configuredSocket = join(home, "custom.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "agy", socketPath: configuredSocket }),
		);
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const probed: string[] = [];
		let probeCount = 0;
		let nextPid = 84_000;
		await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async (socketPath) => {
				probed.push(socketPath);
				return ++probeCount >= 2;
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: () => fakeSpawned(++nextPid),
		});

		expect(probed.length).toBeGreaterThanOrEqual(2);
		expect(probed.every((socketPath) => socketPath === configuredSocket)).toBe(true);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; socket?: string }>;
		};
		expect(saved.processes.find((p) => p.role === "daemon")?.socket).toBe(configuredSocket);
	});

	test("rejects an explicit socket that differs from the configured socketPath before spawning", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-socket-mismatch-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-socket-mismatch-bin-"));
		tempDirs.push(home, binDir);
		const configuredSocket = join(home, "custom.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({ schemaVersion: 1, engine: "agy", socketPath: configuredSocket }),
		);
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const spawned: UpSpawnSpec[] = [];
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				socket: join(home, "other.sock"),
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => true,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(85_001);
				},
			}),
		).rejects.toThrow(SetupError);
		expect(spawned).toEqual([]);
	});

	test("serializes overlapping up invocations so broker and daemon are spawned once and tracked PIDs are preserved", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-overlap-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-overlap-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const spawned: UpSpawnSpec[] = [];
		let nextPid = 40_000;
		let secondUp: Promise<UpResult> | undefined;
		const firstResult = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			lockPollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => spawned.length >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: async (spec) => {
				const pid = ++nextPid;
				spawned.push(spec);
				if (spawned.length === 1) {
					secondUp = runUp(["--bin-dir", binDir], {
						home,
						brokerSettleMs: 0,
						pollIntervalMs: 1,
						lockPollIntervalMs: 1,
						sleep: async () => {},
						log: () => {},
						probeGateway: async () => spawned.length >= 2,
						spawnDetached: (nestedSpec) => {
							const nestedPid = ++nextPid;
							spawned.push(nestedSpec);
							return fakeSpawned(nestedPid);
						},
					});
					// Give the overlapping invocation time to reach the lifecycle lock while
					// this invocation still holds it before its broker PID is persisted.
					await Bun.sleep(100);
				}
				return fakeSpawned(pid);
			},
		});
		if (!secondUp) throw new Error("expected overlapping up invocation");
		const secondResult = await secondUp;

		expect(firstResult.alreadyRunning).toBe(false);
		expect(secondResult.alreadyRunning).toBe(true);
		expect(spawned.map((spec) => spec.args[0])).toEqual(["broker", "daemon"]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number }>;
		};
		expect(saved.processes.map((proc) => [proc.role, proc.pid])).toEqual([
			["broker", 40_001],
			["daemon", 40_002],
		]);
	});

	test("serializes up and down so down waits for an in-progress up before stopping the stack", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-overlap-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-down-overlap-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const events: string[] = [];
		let nextPid = 41_000;
		let probes = 0;
		let readyEnteredResolve!: () => void;
		const readyEntered = new Promise<void>((resolve) => {
			readyEnteredResolve = resolve;
		});
		let releaseReadyResolve!: () => void;
		const releaseReady = new Promise<void>((resolve) => {
			releaseReadyResolve = resolve;
		});
		let upDone = false;

		const upPromise = runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			lockPollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => {
				probes++;
				if (probes === 1) return false;
				events.push("up:waiting-ready");
				readyEnteredResolve();
				await releaseReady;
				return true;
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				const pid = ++nextPid;
				events.push(`spawn:${spec.args[0]}`);
				return fakeSpawned(pid);
			},
		}).then((result) => {
			upDone = true;
			events.push("up:done");
			return result;
		});
		await readyEntered;

		const alive = new Set([41_001, 41_002]);
		let shutdownSawUpDone: boolean | undefined;
		const downPromise = runDown({
			home,
			lockPollIntervalMs: 1,
			log: () => {},
			shutdownGateway: async () => {
				shutdownSawUpDone = upDone;
				events.push("down:shutdown");
				return true;
			},
			verifyProcess: (proc) => alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid) => {
				alive.delete(pid);
				events.push(`down:kill:${pid}`);
			}),
			sleep: async () => {},
		});
		await Bun.sleep(50);
		releaseReadyResolve();
		const [upResult, downResult] = await Promise.all([upPromise, downPromise]);

		expect(shutdownSawUpDone).toBe(true);
		expect(upResult.alreadyRunning).toBe(false);
		expect(downResult.stoppedPids.map((proc) => proc.role)).toEqual(["daemon", "broker"]);
		expect(downResult.stoppedPids.map((proc) => proc.pid)).toEqual([41_002, 41_001]);
		expect(events.indexOf("down:shutdown")).toBeGreaterThan(events.indexOf("up:done"));
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("holds the lifecycle lock across setup and spawn so a concurrent down waits for startup", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-setup-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-down-setup-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const events: string[] = [];
		const alive = new Set<number>();
		let nextPid = 43_000;
		let probes = 0;
		let setupEnteredResolve!: () => void;
		const setupEntered = new Promise<void>((resolve) => {
			setupEnteredResolve = resolve;
		});
		let releaseSetupResolve!: () => void;
		const releaseSetup = new Promise<void>((resolve) => {
			releaseSetupResolve = resolve;
		});
		let spawnEnteredResolve!: () => void;
		const spawnEntered = new Promise<void>((resolve) => {
			spawnEnteredResolve = resolve;
		});
		let releaseSpawnResolve!: () => void;
		const releaseSpawn = new Promise<void>((resolve) => {
			releaseSpawnResolve = resolve;
		});
		let upDone = false;

		const upPromise = runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			lockPollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			runSetupFn: async () => {
				events.push("setup:enter");
				setupEnteredResolve();
				await releaseSetup;
				await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
				events.push("setup:done");
			},
			runSpawnFn: async () => {
				events.push("spawn:enter");
				spawnEnteredResolve();
				await releaseSpawn;
				await mkdir(join(home, "workspace"), { recursive: true });
				await writeFile(join(home, "workspace", "SOUL.md"), "# Soul\n");
				events.push("spawn:done");
			},
			probeGateway: async () => ++probes >= 2,
			spawnDetached: (spec) => {
				const pid = ++nextPid;
				alive.add(pid);
				events.push(`spawn:${spec.args[0]}`);
				return fakeSpawned(pid);
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
		}).then((result) => {
			upDone = true;
			events.push("up:done");
			return result;
		});
		await setupEntered;

		let downSettled = false;
		let shutdownCalls = 0;
		const downPromise = runDown({
			home,
			lockPollIntervalMs: 1,
			log: () => {},
			shutdownGateway: async () => {
				shutdownCalls++;
				events.push("down:shutdown");
				return true;
			},
			verifyProcess: (proc) => alive.has(proc.pid),
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid) => {
				alive.delete(pid);
				events.push(`down:kill:${pid}`);
			}),
			sleep: async () => {},
		}).then((result) => {
			downSettled = true;
			events.push("down:done");
			return result;
		});
		await Bun.sleep(50);
		expect(downSettled).toBe(false);
		expect(shutdownCalls).toBe(0);
		await expect(
			runDown({
				home,
				lockTimeoutMs: 20,
				lockPollIntervalMs: 1,
				log: () => {},
				shutdownGateway: async () => true,
			}),
		).rejects.toThrow(/lifecycle lock timed out after 20ms.*another gajaeway up is in progress/);

		releaseSetupResolve();
		await spawnEntered;
		await Bun.sleep(50);
		expect(downSettled).toBe(false);
		expect(shutdownCalls).toBe(0);

		releaseSpawnResolve();
		const [upResult, downResult] = await Promise.all([upPromise, downPromise]);
		expect(upDone).toBe(true);
		expect(upResult.alreadyRunning).toBe(false);
		expect(shutdownCalls).toBe(1);
		expect(downResult.stoppedPids.map((proc) => proc.role)).toEqual(["daemon", "broker"]);
		expect(events.indexOf("down:shutdown")).toBeGreaterThan(events.indexOf("up:done"));
	});

	test("reclaims a dead holder's lifecycle lock without a surviving child keeping it held", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-dead-lock-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-dead-lock-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const holder = Bun.spawn(
			[
				process.execPath,
				join(import.meta.dir, "fixtures", "hold-lifecycle-lock.ts"),
				join(home, "lifecycle.lock"),
				"--child",
			],
			{ stdin: "ignore", stdout: "pipe", stderr: "inherit" },
		);
		let childPid: number | undefined;
		try {
			const lines = await readLines(holder.stdout, 2);
			expect(lines[0]).toBe("locked");
			expect(lines[1]).toMatch(/^child \d+$/);
			childPid = Number(lines[1]?.slice("child ".length));

			let upSettled = false;
			const upPromise = runUp(["--bin-dir", binDir], {
				home,
				lockTimeoutMs: 5_000,
				lockPollIntervalMs: 1,
				log: () => {},
				probeGateway: async () => true,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: () => undefined,
			}).then((result) => {
				upSettled = true;
				return result;
			});
			await Bun.sleep(50);
			expect(upSettled).toBe(false);

			holder.kill("SIGKILL");
			await holder.exited;
			const result = await upPromise;
			expect(result.alreadyRunning).toBe(true);
			expect(() => process.kill(childPid as number, 0)).not.toThrow();
		} finally {
			try {
				holder.kill("SIGKILL");
			} catch {}
			await holder.exited.catch(() => {});
			if (childPid !== undefined) {
				try {
					process.kill(childPid, "SIGKILL");
				} catch {}
			}
		}
	});

	test("times out with an error identifying the in-progress operation while a live lifecycle lock is held", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-live-lock-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-live-lock-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		let probes = 0;
		let nextPid = 42_000;
		let readyEnteredResolve!: () => void;
		const readyEntered = new Promise<void>((resolve) => {
			readyEnteredResolve = resolve;
		});
		let releaseReadyResolve!: () => void;
		const releaseReady = new Promise<void>((resolve) => {
			releaseReadyResolve = resolve;
		});
		const firstUp = runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			lockPollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => {
				probes++;
				if (probes === 1) return false;
				readyEnteredResolve();
				await releaseReady;
				return true;
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: () => fakeSpawned(++nextPid),
		});
		await readyEntered;
		try {
			await expect(
				runUp(["--bin-dir", binDir], {
					home,
					lockTimeoutMs: 30,
					lockPollIntervalMs: 2,
					log: () => {},
					probeGateway: async () => true,
				}),
			).rejects.toThrow(/lifecycle lock timed out after 30ms.*another gajaeway up is in progress for home=/);
			await expect(
				runDown({
					home,
					lockTimeoutMs: 30,
					lockPollIntervalMs: 2,
					log: () => {},
					shutdownGateway: async () => true,
				}),
			).rejects.toThrow(/lifecycle lock timed out after 30ms.*another gajaeway up is in progress for home=/);
		} finally {
			releaseReadyResolve();
			await firstUp;
		}
	});

	test("classifies a responding gateway as live but not ready while readiness.ready is false", () => {
		expect(gatewayProbeStateFromStatus({ readiness: { ready: false } })).toEqual({ live: true, ready: false });
		expect(gatewayProbeStateFromStatus({ readiness: { ready: true } })).toEqual({ live: true, ready: true });
		expect(gatewayProbeStateFromStatus({})).toEqual({ live: true, ready: false });
	});

	test("waits for readiness during a live restart drain without spawning a competing gateway", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-drain-wait-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");

		const spawned: UpSpawnSpec[] = [];
		let probes = 0;
		const res = await runUp([], {
			home,
			timeoutMs: 5_000,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => {
				probes++;
				return probes < 3 ? { live: true, ready: false } : { live: true, ready: true };
			},
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(99_001);
			},
		});

		expect(probes).toBeGreaterThanOrEqual(3);
		expect(spawned).toEqual([]);
		expect(res.alreadyRunning).toBe(true);
	});

	test("fails closed with a readiness diagnostic when a live gateway never reports ready", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-drain-timeout-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");

		const spawned: UpSpawnSpec[] = [];
		await expect(
			runUp([], {
				home,
				timeoutMs: 20,
				pollIntervalMs: 1,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => ({ live: true, ready: false }),
				spawnDetached: (spec) => {
					spawned.push(spec);
					return fakeSpawned(99_002);
				},
			}),
		).rejects.toThrow(/gateway is running but not ready \(readiness\.ready=false\)/);
		expect(spawned).toEqual([]);
	});

	test("terminates and confirms a spawned child when its PID registration identity is unavailable", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-register-fail-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-register-fail-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });

		const events: string[] = [];
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				timeoutMs: 50,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => false,
				readProcessStartIdentity: () => undefined,
				spawnDetached: () => {
					events.push("spawn");
					return fakeSpawned(98_001, {
						onTerminate: async () => {
							await Bun.sleep(5);
							events.push("terminate-exit-confirmed");
						},
						onRelease: () => events.push("release"),
					});
				},
			}),
		).rejects.toThrow(/failed to read a stable start identity for broker pid=98001/);

		expect(events).toEqual(["spawn", "terminate-exit-confirmed", "release"]);
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("terminates and confirms a spawned child when PID-file persistence fails", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-persist-fail-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-persist-fail-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		// Make the atomic rename target a directory so PID-file persistence fails after spawn.
		await mkdir(join(home, "up-pids.json"), { recursive: true });

		const events: string[] = [];
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				timeoutMs: 50,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => false,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: () => {
					events.push("spawn");
					return fakeSpawned(98_002, {
						onTerminate: () => {
							events.push("terminate");
						},
						onRelease: () => {
							events.push("release");
						},
					});
				},
			}),
		).rejects.toThrow();

		expect(events).toEqual(["spawn", "terminate", "release"]);
	});

	test("terminates a spawned child when the CLI is interrupted before PID registration completes", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-interrupt-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-interrupt-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		const childPidPath = join(home, "child.pid");
		const gatewayBin = join(binDir, "gajaeway-gateway");
		await writeFile(gatewayBin, `#!/bin/sh\nprintf '%s' "$$" > "$GAJAEWAY_UP_TEST_CHILD_PID_PATH"\nexec sleep 30\n`, {
			mode: 0o755,
		});

		const fixture = Bun.spawn(
			[process.execPath, join(import.meta.dir, "fixtures", "up-interrupt-fixture.ts"), home, binDir],
			{
				env: { ...process.env, GAJAEWAY_UP_TEST_CHILD_PID_PATH: childPidPath },
				stdin: "ignore",
				stdout: "ignore",
				stderr: "pipe",
			},
		);
		let childPid: number | undefined;
		try {
			for (let attempt = 0; attempt < 200 && childPid === undefined; attempt++) {
				try {
					const raw = (await readFile(childPidPath, "utf8")).trim();
					if (raw.length > 0) childPid = Number(raw);
				} catch {
					await Bun.sleep(10);
				}
			}
			if (childPid === undefined) {
				const stderr = await new Response(fixture.stderr).text();
				throw new Error(`fixture child did not start: ${stderr}`);
			}
			expect(childPid).toBeGreaterThan(1);
			fixture.kill("SIGINT");
			const exitCode = await fixture.exited;
			expect(exitCode === null || exitCode === 130).toBe(true);
			let alive = true;
			for (let attempt = 0; attempt < 100; attempt++) {
				try {
					process.kill(childPid, 0);
					await Bun.sleep(10);
				} catch {
					alive = false;
					break;
				}
			}
			expect(alive).toBe(false);
		} finally {
			if (childPid !== undefined) {
				try {
					process.kill(childPid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
			fixture.kill("SIGKILL");
			await fixture.exited.catch(() => {});
		}
	});

	test("revalidates tracked adapters after the readiness probe so a dead adapter is launched again", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-adapter-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-adapter-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botToken: "xoxb-1" }));
		for (const name of ["gajaeway-gateway", "gajaeway-slack"]) {
			await writeFile(join(binDir, name), "#!/bin/sh\n", { mode: 0o755 });
		}
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 95_001,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:95001",
					},
					{
						role: "adapter-slack",
						pid: 95_002,
						cmd: join(binDir, "gajaeway-slack"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:95002",
					},
				],
			}),
		);

		const alive = new Set([95_001, 95_002]);
		const spawned: UpSpawnSpec[] = [];
		const logs: string[] = [];
		const res = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: (line) => logs.push(line),
			verifyProcess: (proc) => alive.has(proc.pid),
			probeGateway: async () => {
				alive.delete(95_002);
				return true;
			},
			readConnectedClients: async () => [],
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(95_100);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned.map((spec) => spec.cmd)).toEqual([join(binDir, "gajaeway-slack")]);
		expect(logs.join("\n")).toContain("Started adapters: slack");
		expect(logs.join("\n")).not.toContain("Running adapters: slack");
	});

	test("revalidates a tracked daemon after the initial probe so a dead daemon is replaced", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-daemon-probe-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-daemon-probe-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 97_001,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:97001",
					},
				],
			}),
		);

		const alive = new Set([97_001]);
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 97_100;
		let probes = 0;
		const res = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			timeoutMs: 1_000,
			sleep: async () => {},
			log: () => {},
			verifyProcess: (proc) => alive.has(proc.pid),
			probeGateway: async () => {
				probes++;
				if (probes === 1) {
					alive.delete(97_001);
					return { live: false, ready: false };
				}
				return { live: true, ready: true };
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(res.alreadyRunning).toBe(false);
		expect(spawned.map((spec) => spec.args[0])).toEqual(["broker", "daemon"]);
	});

	test("replaces a tracked daemon that exits while waiting for readiness instead of timing out", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-daemon-poll-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-stale-daemon-poll-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 97_201,
						cmd: join(binDir, "gajaeway-gateway"),
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:97201",
					},
				],
			}),
		);

		const alive = new Set([97_201]);
		const spawned: UpSpawnSpec[] = [];
		let nextPid = 97_300;
		let probes = 0;
		const res = await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			timeoutMs: 1_000,
			sleep: async () => {},
			log: () => {},
			verifyProcess: (proc) => alive.has(proc.pid),
			probeGateway: async () => {
				probes++;
				if (probes === 1) return { live: false, ready: false };
				if (probes === 2) {
					alive.delete(97_201);
					return { live: false, ready: false };
				}
				return { live: true, ready: true };
			},
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(++nextPid);
			},
		});

		expect(res.alreadyRunning).toBe(false);
		expect(spawned.map((spec) => spec.args[0])).toEqual(["broker", "daemon"]);
	});

	test("removes registration signal handlers after a successful PID record", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-handler-cleanup-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-handler-cleanup-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		const before = {
			SIGINT: process.listenerCount("SIGINT"),
			SIGTERM: process.listenerCount("SIGTERM"),
			SIGHUP: process.listenerCount("SIGHUP"),
			SIGQUIT: process.listenerCount("SIGQUIT"),
		};

		let probes = 0;
		let nextPid = 96_000;
		await runUp(["--bin-dir", binDir], {
			home,
			brokerSettleMs: 0,
			pollIntervalMs: 1,
			sleep: async () => {},
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: () => fakeSpawned(++nextPid),
		});

		expect(process.listenerCount("SIGINT")).toBe(before.SIGINT);
		expect(process.listenerCount("SIGTERM")).toBe(before.SIGTERM);
		expect(process.listenerCount("SIGHUP")).toBe(before.SIGHUP);
		expect(process.listenerCount("SIGQUIT")).toBe(before.SIGQUIT);
	});

	test("down stops a verified real process through a pidfd or fails closed when unavailable", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-pidfd-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const child = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore", detached: true });
		try {
			const startIdentity = await realProcessStartIdentity(child.pid);
			expect(startIdentity).toBeDefined();
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "adapter-pidfd",
							pid: child.pid,
							cmd: "sleep",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity,
						},
					],
				}),
			);
			const capability = openProcessOwnershipHandle(child.pid);
			const supportsPidfd = capability !== undefined;
			capability?.close();
			if (supportsPidfd) {
				const result = await runDown({ home, log: () => {}, pollIntervalMs: 5, stopTimeoutMs: 2_000 });
				expect(result.stoppedPids.map((proc) => proc.pid)).toEqual([child.pid]);
				expect(result.retainedPids).toEqual([]);
				expect(await child.exited).toBeGreaterThanOrEqual(0);
				await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
			} else {
				await expect(runDown({ home, log: () => {}, pollIntervalMs: 5, stopTimeoutMs: 2_000 })).rejects.toThrow(
					/atomic pidfd process binding is unavailable/,
				);
				expect(() => process.kill(child.pid, 0)).not.toThrow();
			}
		} finally {
			try {
				child.kill("SIGKILL");
			} catch {
				// Already exited.
			}
			await child.exited.catch(() => {});
		}
	});

	test("does not terminate already-tracked children when interrupted after PID registration", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-post-register-sigint-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-post-register-sigint-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		const startedPidsPath = join(home, "started-pids.txt");
		await writeFile(
			join(binDir, "gajaeway-gateway"),
			`#!/bin/sh\nprintf '%s=%s\\n' "$1" "$$" >> "$GAJAEWAY_UP_TEST_PID_FILE_PATH"\nexec sleep 30\n`,
			{ mode: 0o755 },
		);
		const fixture = Bun.spawn(
			[
				process.execPath,
				join(import.meta.dir, "fixtures", "up-interrupt-fixture.ts"),
				home,
				binDir,
				"after-registration",
			],
			{
				env: { ...process.env, GAJAEWAY_UP_TEST_PID_FILE_PATH: startedPidsPath },
				stdin: "ignore",
				stdout: "ignore",
				stderr: "pipe",
			},
		);
		let trackedPids: number[] = [];
		try {
			for (let attempt = 0; attempt < 300; attempt++) {
				const raw = await readFile(join(home, "up-pids.json"), "utf8").catch(() => "");
				if (raw.length > 0) {
					const saved = JSON.parse(raw) as { processes?: Array<{ role?: string; pid?: number }> };
					const roles = new Set((saved.processes ?? []).map((proc) => proc.role));
					if (roles.has("broker") && roles.has("daemon")) {
						trackedPids = (saved.processes ?? [])
							.map((proc) => proc.pid)
							.filter((pid): pid is number => typeof pid === "number" && pid > 1);
						break;
					}
				}
				await Bun.sleep(10);
			}
			if (trackedPids.length < 2) {
				const stderr = await new Response(fixture.stderr).text();
				throw new Error(`fixture did not register broker/daemon: ${stderr}`);
			}
			fixture.kill("SIGINT");
			const exitCode = await fixture.exited;
			expect(exitCode === null || exitCode === 130).toBe(true);
			for (const pid of trackedPids) {
				expect(() => process.kill(pid, 0)).not.toThrow();
			}
		} finally {
			for (const pid of trackedPids) {
				try {
					process.kill(pid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
			fixture.kill("SIGKILL");
			await fixture.exited.catch(() => {});
		}
	});

	test("without a pidfd, down never signals a process whose recorded identity no longer matches", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-reused-pid-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const child = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore", detached: true });
		try {
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "adapter-reused",
							pid: child.pid,
							cmd: "sleep",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "an-earlier-process",
						},
					],
				}),
			);
			const result = await runDown({ home, log: () => {}, openProcessOwnershipHandle: () => undefined });
			expect(result.stoppedPids).toEqual([]);
			expect(() => process.kill(child.pid, 0)).not.toThrow();
		} finally {
			child.kill("SIGKILL");
			await child.exited.catch(() => {});
		}
	});

	test("adopts a marked untracked daemon before taking the already-running fast path", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-adopt-untracked-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		const orphan = {
			role: "daemon",
			pid: 97_650,
			cmd: "/bin/gajaeway-gateway",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:orphan-daemon",
		};
		const spawned: UpSpawnSpec[] = [];
		const res = await runUp([], {
			home,
			skipSetup: true,
			skipSpawn: true,
			log: () => {},
			probeGateway: async () => true,
			readConnectedClients: async () => [],
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => proc.pid === orphan.pid && proc.startIdentity === orphan.startIdentity,
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(99_999);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes).toEqual([
			expect.objectContaining({ role: "daemon", pid: 97_650, startIdentity: "seam:orphan-daemon" }),
		]);
	});

	test("down reconciles and stops a marked untracked process missing from up-pids.json", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-adopt-untracked-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const orphan = {
			role: "adapter-slack",
			pid: 97_700,
			cmd: "/bin/gajaeway-slack",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:orphan-adapter",
		};
		const alive = new Set([orphan.pid]);
		const killed: Array<[number, NodeJS.Signals]> = [];
		const res = await runDown({
			home,
			log: () => {},
			probeGateway: async () => false,
			shutdownGateway: async () => false,
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => alive.has(proc.pid) && proc.startIdentity === orphan.startIdentity,
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
				alive.delete(pid);
			}),
			stopTimeoutMs: 1_000,
			pollIntervalMs: 5,
			sleep: async () => {},
		});

		expect(killed).toEqual([[orphan.pid, "SIGTERM"]]);
		expect(res.stoppedPids.map((proc) => proc.pid)).toEqual([orphan.pid]);
		expect(res.retainedPids).toEqual([]);
		expect(res.unmanagedLive).toBe(false);
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("down discovers and stops a real marked detached child missing from up-pids.json", async () => {
		if (process.platform !== "linux") return;
		const capability = openProcessOwnershipHandle(process.pid);
		if (capability === undefined) return;
		capability.close();
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-real-untracked-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-down-real-untracked-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const script = join(binDir, "gajaeway-gateway");
		await writeFile(script, `#!${process.execPath}\nsetTimeout(() => {}, 30_000);\n`, { mode: 0o755 });
		const marker = Buffer.from(JSON.stringify({ home, role: "daemon", cmd: script }), "utf8").toString("base64url");
		const child = Bun.spawn([script, "daemon"], {
			env: { ...process.env, GAJAEWAY_UP_LAUNCH: marker },
			stdin: "ignore",
			stdout: "ignore",
			stderr: "ignore",
			detached: true,
		});
		try {
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				pollIntervalMs: 5,
				stopTimeoutMs: 2_000,
			});
			// The real child may already be a grandchild after shebang exec; the scanner
			// identifies the launched PID directly, so it must appear in stoppedPids.
			expect(res.stoppedPids.map((proc) => proc.pid)).toContain(child.pid);
			expect(res.retainedPids).toEqual([]);
			await expect(child.exited).resolves.toBeDefined();
		} finally {
			try {
				child.kill("SIGKILL");
			} catch {
				// Already exited.
			}
			await child.exited.catch(() => {});
		}
	});

	test("default discovery ignores a marked descendant whose argv is not an exact up launch", async () => {
		if (process.platform !== "linux") return;
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-descendant-marker-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-descendant-marker-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const script = join(binDir, "gajaeway-gateway");
		await writeFile(script, `#!${process.execPath}\nsetTimeout(() => {}, 30_000);\n`, { mode: 0o755 });
		const marker = Buffer.from(JSON.stringify({ home, role: "broker", cmd: script }), "utf8").toString("base64url");
		const child = Bun.spawn([script, "broker-agent", "other"], {
			env: { ...process.env, GAJAEWAY_UP_LAUNCH: marker },
			stdin: "ignore",
			stdout: "ignore",
			stderr: "ignore",
			detached: true,
		});
		try {
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				pollIntervalMs: 5,
				stopTimeoutMs: 200,
			});
			expect(res.stoppedPids).toEqual([]);
			expect(res.retainedPids).toEqual([]);
			expect(() => process.kill(child.pid, 0)).not.toThrow();
		} finally {
			try {
				child.kill("SIGKILL");
			} catch {
				// Already exited.
			}
			await child.exited.catch(() => {});
		}
	});

	test("up replaces a stale tracked record when an adopted orphan reuses its PID with a new start identity", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-adopt-reused-pid-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "broker",
						pid: 97_701,
						cmd: "/bin/gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:old-broker",
					},
				],
			}),
		);
		const orphan = {
			role: "broker",
			pid: 97_701,
			cmd: "/bin/gajaeway-gateway",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:new-broker",
		};
		const spawned: UpSpawnSpec[] = [];
		const res = await runUp([], {
			home,
			skipSetup: true,
			skipSpawn: true,
			log: () => {},
			probeGateway: async () => true,
			readConnectedClients: async () => [],
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => proc.startIdentity === "seam:new-broker",
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: (spec) => {
				spawned.push(spec);
				return fakeSpawned(99_998);
			},
		});

		expect(res.alreadyRunning).toBe(true);
		expect(spawned).toEqual([]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ pid: number; startIdentity?: string }>;
		};
		expect(saved.processes).toEqual([
			expect.objectContaining({ role: "broker", pid: 97_701, startIdentity: "seam:new-broker" }),
		]);
	});

	test("down replaces a stale PID record with the verified orphan that reused its PID", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-adopt-reused-pid-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "adapter-slack",
						pid: 97_702,
						cmd: "/bin/gajaeway-slack",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:old-adapter",
					},
				],
			}),
		);
		const orphan = {
			role: "adapter-slack",
			pid: 97_702,
			cmd: "/bin/gajaeway-slack",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:new-adapter",
		};
		const alive = new Set([orphan.pid]);
		const killed: Array<[number, NodeJS.Signals]> = [];
		const res = await runDown({
			home,
			log: () => {},
			probeGateway: async () => false,
			shutdownGateway: async () => false,
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => alive.has(proc.pid) && proc.startIdentity === "seam:new-adapter",
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
				alive.delete(pid);
			}),
			stopTimeoutMs: 1_000,
			pollIntervalMs: 5,
			sleep: async () => {},
		});

		expect(killed).toEqual([[orphan.pid, "SIGTERM"]]);
		expect(res.stoppedPids.map((proc) => proc.pid)).toEqual([orphan.pid]);
		expect(res.retainedPids).toEqual([]);
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("up drops a stale cross-role record sharing an adopted orphan's reused PID", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-adopt-cross-role-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 97_703,
						cmd: "/bin/gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:old-daemon",
					},
				],
			}),
		);
		const orphan = {
			role: "broker",
			pid: 97_703,
			cmd: "/bin/gajaeway-gateway",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:new-broker",
		};
		const res = await runUp([], {
			home,
			skipSetup: true,
			skipSpawn: true,
			log: () => {},
			probeGateway: async () => true,
			readConnectedClients: async () => [],
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => proc.startIdentity === "seam:new-broker",
			readProcessStartIdentity: (pid) => `seam:${pid}`,
			spawnDetached: () => fakeSpawned(99_997),
		});

		expect(res.alreadyRunning).toBe(true);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes).toEqual([
			expect.objectContaining({ role: "broker", pid: 97_703, startIdentity: "seam:new-broker" }),
		]);
	});

	test("down deduplicates multiple stale same-PID records and stops the verified orphan", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-down-adopt-duplicate-pid-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const staleRecord = (role: string) => ({
			role,
			pid: 97_704,
			cmd: "/bin/gajaeway-gateway",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: `seam:old-${role}`,
		});
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({ processes: [staleRecord("daemon"), staleRecord("broker")] }),
		);
		const orphan = {
			role: "adapter-slack",
			pid: 97_704,
			cmd: "/bin/gajaeway-slack",
			startedAt: "2026-12-30T00:00:00Z",
			startIdentity: "seam:new-adapter",
		};
		const alive = new Set([orphan.pid]);
		const killed: Array<[number, NodeJS.Signals]> = [];
		const res = await runDown({
			home,
			log: () => {},
			probeGateway: async () => false,
			shutdownGateway: async () => false,
			findUntrackedProcesses: () => [orphan],
			verifyProcess: (proc) => alive.has(proc.pid) && proc.startIdentity === "seam:new-adapter",
			openProcessOwnershipHandle: fakeOwnershipHandleOpener((pid, sig) => {
				killed.push([pid, sig]);
				alive.delete(pid);
			}),
			stopTimeoutMs: 1_000,
			pollIntervalMs: 5,
			sleep: async () => {},
		});

		expect(killed).toEqual([[orphan.pid, "SIGTERM"]]);
		expect(res.stoppedPids.map((proc) => proc.pid)).toEqual([orphan.pid]);
		expect(res.retainedPids).toEqual([]);
		await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("default discovery rejects an exact-argv marked child whose parent also carries the marker", async () => {
		if (process.platform !== "linux") return;
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-marked-parent-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-marked-parent-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const script = join(binDir, "gajaeway-gateway");
		const childPidPath = join(home, "marked-child.pid");
		const source = `#!${process.execPath}\nconst self = ${JSON.stringify(script)};\nconst args = process.argv.slice(2);\nif (args[0] === "broker") {\n  setTimeout(() => {}, 30_000);\n} else {\n  const child = Bun.spawn([self, "broker"], { stdin: "ignore", stdout: "ignore", stderr: "ignore", env: process.env });\n  Bun.write(process.env.GAJAEWAY_TEST_CHILD_PID_PATH, String(child.pid));\n  setTimeout(() => {}, 30_000);\n}\n`;
		await writeFile(script, source, { mode: 0o755 });
		const marker = Buffer.from(JSON.stringify({ home, role: "broker", cmd: script }), "utf8").toString("base64url");
		const parent = Bun.spawn([script, "wrapper"], {
			env: {
				...process.env,
				GAJAEWAY_UP_LAUNCH: marker,
				GAJAEWAY_TEST_CHILD_PID_PATH: childPidPath,
			},
			stdin: "ignore",
			stdout: "ignore",
			stderr: "ignore",
			detached: true,
		});
		let childPid: number | undefined;
		try {
			for (let attempt = 0; attempt < 200 && childPid === undefined; attempt++) {
				try {
					const raw = (await readFile(childPidPath, "utf8")).trim();
					if (raw.length > 0) childPid = Number(raw);
				} catch {
					await Bun.sleep(10);
				}
			}
			if (childPid === undefined) throw new Error("marked parent did not spawn child");
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				pollIntervalMs: 5,
				stopTimeoutMs: 200,
			});
			expect(res.stoppedPids).toEqual([]);
			expect(res.retainedPids).toEqual([]);
			expect(() => process.kill(parent.pid, 0)).not.toThrow();
			expect(() => process.kill(childPid as number, 0)).not.toThrow();
		} finally {
			if (childPid !== undefined) {
				try {
					process.kill(childPid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
			try {
				parent.kill("SIGKILL");
			} catch {
				// Already exited.
			}
			await parent.exited.catch(() => {});
		}
	});

	test("parses BSD ps environment output for non-Linux launch discovery", () => {
		expect([...UNIX_UP_LAUNCH_PROCESS_TABLE_ARGS]).toEqual(["-A", "-ww", "-E", "-o", "pid=,command="]);
		const home = "/tmp/gajaeway-home";
		const token = Buffer.from(
			JSON.stringify({ home, role: "adapter-slack", cmd: "/opt/gajaeway-slack" }),
			"utf8",
		).toString("base64url");
		const stdout = `
		  42111 /opt/gajaeway-slack GAJAEWAY_HOME=${home} GAJAEWAY_UP_LAUNCH=${token}
		  42222 /other/gajaeway-slack GAJAEWAY_UP_LAUNCH=not-a-marker
		`;
		expect(parsePsLaunchProcesses(stdout, home)).toEqual([
			{
				pid: 42_111,
				token,
				marker: { home, role: "adapter-slack", cmd: "/opt/gajaeway-slack" },
			},
		]);
	});

	test("keeps a marker-carried stop endpoint for macOS orphan reconciliation", () => {
		const home = "/tmp/gajaeway-home";
		const stopEndpoint = { directory: "/tmp/gajaeway-home/.up-stop" };
		const token = Buffer.from(
			JSON.stringify({ home, role: "daemon", cmd: "/opt/gajaeway-gateway", stopEndpoint }),
			"utf8",
		).toString("base64url");
		expect(parsePsLaunchProcesses(` 53111 /opt/gajaeway-gateway daemon GAJAEWAY_UP_LAUNCH=${token}\n`, home)).toEqual([
			{
				pid: 53_111,
				token,
				marker: { home, role: "daemon", cmd: "/opt/gajaeway-gateway", stopEndpoint },
			},
		]);
		const leaky = Buffer.from(
			JSON.stringify({
				home,
				role: "daemon",
				cmd: "/opt/gajaeway-gateway",
				stopEndpoint: { ...stopEndpoint, token: "orphan-secret" },
			}),
			"utf8",
		).toString("base64url");
		expect(parsePsLaunchProcesses(` 53112 /opt/gajaeway-gateway daemon GAJAEWAY_UP_LAUNCH=${leaky}\n`, home)).toEqual(
			[],
		);
	});

	test("reconciles and stops an orphaned marked role via its token file without a token in the marker", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-orphan-stop-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-orphan-bin-"));
		tempDirs.push(home, binDir);
		const stopModuleUrl = new URL("../../home/src/up-stop.ts", import.meta.url).href;
		const scriptPath = join(binDir, "gajaeway-gateway");
		await writeFile(
			scriptPath,
			`#!${process.execPath}\nimport { installUpStopEndpoint } from ${JSON.stringify(stopModuleUrl)};\nawait installUpStopEndpoint({ onStop: () => process.exit(0) });\nsetInterval(() => {}, 1000);\n`,
			{ mode: 0o755 },
		);
		const directory = await resolveUpStopDirectory(home);
		const token = "orphan-recovery-token";
		const marker = Buffer.from(
			JSON.stringify({ home, role: "broker", cmd: scriptPath, stopEndpoint: { directory } }),
			"utf8",
		).toString("base64url");
		expect(marker).not.toContain(token);
		const child = Bun.spawn([scriptPath, "broker"], {
			cwd: home,
			env: {
				...process.env,
				GAJAEWAY_HOME: home,
				[UP_STOP_DIRECTORY_ENV]: directory,
				[UP_STOP_TOKEN_ENV]: token,
				GAJAEWAY_UP_LAUNCH: marker,
			},
			stdin: "ignore",
			stdout: "ignore",
			stderr: "ignore",
			detached: true,
		});
		try {
			let control: { socketPath: string; token: string } | undefined;
			const deadline = Date.now() + 5_000;
			while (Date.now() < deadline) {
				control = await readUpStopControl(directory, child.pid);
				if (control !== undefined) {
					const ping = await requestUpStopControl(control, "ping", { expectedPid: child.pid, timeoutMs: 100 });
					if (ping.ok) break;
				}
				await Bun.sleep(10);
			}
			expect(control).toBeDefined();
			if (control === undefined) throw new Error("orphan stop control did not become ready");
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				openProcessOwnershipHandle: () => undefined,
				stopTimeoutMs: 5_000,
				pollIntervalMs: 5,
			});
			expect(res.stoppedPids.map((proc) => [proc.role, proc.pid])).toEqual([["broker", child.pid]]);
			expect(await child.exited).toBe(0);
		} finally {
			try {
				process.kill(child.pid, "SIGKILL");
			} catch {
				// Already exited.
			}
			await child.exited.catch(() => {});
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("non-Linux command-text validation requires the exact launch path and role arguments", () => {
		const broker = { home: "/tmp/gajaeway-home", role: "broker", cmd: "/opt/gajaeway-gateway" };
		expect(matchesUpLaunchCommandText("/opt/gajaeway-gateway broker\n", broker)).toBe(true);
		expect(matchesUpLaunchCommandText("/other/gajaeway-gateway broker", broker)).toBe(false);
		expect(matchesUpLaunchCommandText("/opt/gajaeway-gateway broker-agent", broker)).toBe(false);
		const adapter = { home: "/tmp/gajaeway-home", role: "adapter-slack", cmd: "/opt/gajaeway-slack" };
		expect(matchesUpLaunchCommandText("/usr/bin/env bun /opt/gajaeway-slack", adapter)).toBe(true);
		expect(matchesUpLaunchCommandText("/opt/gajaeway-slack --extra", adapter)).toBe(false);
	});

	test("non-Linux parent-marker check rejects marked parents and fails closed on unstable reads", async () => {
		const stableIdentity = async () => "id:parent";
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async (args) => (args.includes("ppid=") ? "200\n" : "wrapper GAJAEWAY_UP_LAUNCH=abc\n"),
				readStartIdentity: stableIdentity,
				selfPid: 999,
			}),
		).toBe(true);
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async (args) => (args.includes("ppid=") ? "200\n" : "wrapper FOO=bar\n"),
				readStartIdentity: stableIdentity,
				selfPid: 999,
			}),
		).toBe(false);
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async (args) => (args.includes("ppid=") ? "200\n" : undefined),
				readStartIdentity: stableIdentity,
				selfPid: 999,
			}),
		).toBe(true);
		let identityReads = 0;
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async (args) => (args.includes("ppid=") ? "200\n" : "wrapper\n"),
				readStartIdentity: async () => (++identityReads % 2 === 1 ? "id:a" : "id:b"),
				selfPid: 999,
			}),
		).toBe(true);
		for (const ppidOutput of [undefined, "", "   \n", "not-a-pid"]) {
			expect(
				await psParentCarriesLaunchMarker(300, {
					runPs: async (args) => (args.includes("ppid=") ? ppidOutput : "wrapper\n"),
					readStartIdentity: stableIdentity,
					selfPid: 999,
				}),
			).toBe(true);
		}
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async (args) => (args.includes("ppid=") ? "200\n" : "wrapper FOO=bar\n"),
				readStartIdentity: async () => undefined,
				selfPid: 999,
			}),
		).toBe(true);
		expect(
			await psParentCarriesLaunchMarker(300, {
				runPs: async () => "1\n",
				readStartIdentity: stableIdentity,
				selfPid: 999,
			}),
		).toBe(false);
	});

	test("reports a live unmanaged gateway instead of claiming no up-managed stack", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-unmanaged-live-"));
		tempDirs.push(home);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		const logs: string[] = [];
		let shutdownCalls = 0;
		const res = await runDown({
			home,
			log: (line) => logs.push(line),
			probeGateway: async () => ({ live: true, ready: true }),
			shutdownGateway: async () => {
				shutdownCalls++;
				return true;
			},
		});

		expect(res.unmanagedLive).toBe(true);
		expect(res.daemonStopped).toBe(false);
		expect(res.stoppedPids).toEqual([]);
		expect(res.retainedPids).toEqual([]);
		expect(shutdownCalls).toBe(0);
		const text = logs.join("\n");
		expect(text).toContain("gateway is live");
		expect(text).toContain("no PID-tracked up-managed stack");
		expect(text).toContain("Refusing to signal");
		expect(text).not.toContain("gajaeway does not appear to be running");
	});

	test("fails closed before graceful shutdown when only a numeric PID fallback would be available", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-preflight-fail-closed-"));
		tempDirs.push(home);
		const socketPath = join(home, "gateway.sock");
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy", socketPath }));
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "daemon",
						pid: 94_001,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:daemon",
						socket: socketPath,
					},
				],
			}),
		);
		let shutdownCalls = 0;
		await expect(
			runDown({
				home,
				shutdownGateway: async () => {
					shutdownCalls++;
					return true;
				},
				verifyProcess: () => true,
				openProcessOwnershipHandle: () => undefined,
				log: () => {},
			}),
		).rejects.toThrow(/atomic pidfd process binding is unavailable.*no ownership-bound stop control/);
		expect(shutdownCalls).toBe(0);
	});

	test("releases the owned handle and reports termination failure when rollback cannot confirm child exit", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-terminate-fail-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-terminate-fail-bin-"));
		tempDirs.push(home, binDir);
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
		await mkdir(join(home, "up-pids.json"), { recursive: true });

		const events: string[] = [];
		await expect(
			runUp(["--bin-dir", binDir], {
				home,
				brokerSettleMs: 0,
				pollIntervalMs: 1,
				timeoutMs: 50,
				sleep: async () => {},
				log: () => {},
				probeGateway: async () => false,
				readProcessStartIdentity: (pid) => `seam:${pid}`,
				spawnDetached: () => {
					events.push("spawn");
					return fakeSpawned(98_003, {
						onTerminate: async () => {
							events.push("terminate-attempt");
							// Let the best-effort tracking retry succeed after the initial persist failed.
							await rm(join(home, "up-pids.json"), { recursive: true, force: true });
							throw new Error("exit unconfirmed");
						},
						onRelease: () => {
							events.push("release");
						},
					});
				},
			}),
		).rejects.toThrow(/termination failed: exit unconfirmed/);
		expect(events).toEqual(["spawn", "terminate-attempt", "release"]);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; startIdentity?: string }>;
		};
		expect(saved.processes).toHaveLength(1);
		expect(saved.processes[0]).toMatchObject({
			role: "broker",
			pid: 98_003,
			startIdentity: "seam:98003",
		});
	});

	test("treats a socket that accepts but fails negotiation as live and unready instead of spawning", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-negotiation-live-"));
		tempDirs.push(home);
		const socketPath = join(home, "gateway.sock");
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy", socketPath }));
		await mkdir(join(home, "workspace"), { recursive: true });
		await writeFile(join(home, "workspace", "SOUL.md"), "# Existing\n");
		const listener = Bun.listen({
			unix: socketPath,
			socket: {
				open(socket) {
					socket.end();
				},
				data() {},
			},
		});
		try {
			const spawned: UpSpawnSpec[] = [];
			await expect(
				runUp([], {
					home,
					timeoutMs: 20,
					pollIntervalMs: 1,
					sleep: async () => {},
					log: () => {},
					spawnDetached: (spec) => {
						spawned.push(spec);
						return fakeSpawned(99_300);
					},
				}),
			).rejects.toThrow(/gateway is running but not ready \(readiness\.ready=false\)/);
			expect(spawned).toEqual([]);
		} finally {
			listener.stop(true);
		}
	});

	test("closes preflight ownership handles when process verification throws", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-preflight-throw-"));
		tempDirs.push(home);
		await writeFile(
			join(home, "up-pids.json"),
			JSON.stringify({
				processes: [
					{
						role: "broker",
						pid: 94_100,
						cmd: "gajaeway-gateway",
						startedAt: "2026-12-30T00:00:00Z",
						startIdentity: "seam:broker",
					},
				],
			}),
		);
		let closed = 0;
		await expect(
			runDown({
				home,
				log: () => {},
				openProcessOwnershipHandle: () => ({
					signal: () => true,
					close: () => {
						closed++;
					},
				}),
				verifyProcess: () => {
					throw new Error("verification exploded");
				},
			}),
		).rejects.toThrow("verification exploded");
		expect(closed).toBe(1);
	});

	test("down stops a verified process without pidfd through its ownership-bound stop control", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-control-"));
		tempDirs.push(home);
		const socketPath = join(home, "role-stop.sock");
		const token = "launch-secret-token";
		let alive = true;
		const ops: string[] = [];
		const server = createServer((socket) => {
			socket.setEncoding("utf8");
			let buffer = "";
			socket.on("data", (chunk: string) => {
				buffer += chunk;
				const newline = buffer.indexOf("\n");
				if (newline < 0) return;
				const request = JSON.parse(buffer.slice(0, newline)) as { op?: string; token?: string };
				ops.push(request.op ?? "");
				if (request.token !== token || (request.op !== "ping" && request.op !== "stop")) {
					socket.end('{"ok":false}\n');
					return;
				}
				if (request.op === "stop") alive = false;
				socket.end(`${JSON.stringify({ ok: true, pid: 94_200 })}\n`);
			});
		});
		await new Promise<void>((resolve, reject) => {
			server.once("error", reject);
			server.listen(socketPath, resolve);
		});
		try {
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "adapter-control",
							pid: 94_200,
							cmd: "/bin/gajaeway-adapter",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "seam:control-adapter",
							stopControl: { socketPath, token },
						},
					],
				}),
			);
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				verifyProcess: () => alive,
				openProcessOwnershipHandle: () => undefined,
				stopTimeoutMs: 1_000,
				pollIntervalMs: 5,
				sleep: async () => {},
			});
			expect(ops).toEqual(["ping", "stop"]);
			expect(res.stoppedPids.map((proc) => proc.pid)).toEqual([94_200]);
			expect(res.retainedPids).toEqual([]);
			await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			await new Promise<void>((resolve) => server.close(() => resolve()));
		}
	});

	test("up and down launch every role through ownership-bound stop control without pidfd", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-e2e-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-e2e-bin-"));
		tempDirs.push(home, binDir);
		const stopModuleUrl = new URL("../../home/src/up-stop.ts", import.meta.url).href;
		const roleScript = `#!${process.execPath}\nimport { installUpStopEndpoint } from ${JSON.stringify(stopModuleUrl)};\nconst stopToken = process.env.GAJAEWAY_UP_STOP_TOKEN ?? "";\nawait installUpStopEndpoint({ onStop: () => process.exit(0) });\nconst inheritedMarker = process.env.GAJAEWAY_UP_LAUNCH ?? "";\nconst child = Bun.spawn([process.execPath, "-e", "process.stdout.write(JSON.stringify(process.env))"], { env: process.env, stdin: "ignore", stdout: "pipe", stderr: "ignore" });\nconst childOutput = await new Response(child.stdout).text();\nawait child.exited;\nawait Bun.write((process.env.GAJAEWAY_HOME ?? ".") + "/leak-" + process.pid + ".json", JSON.stringify({ token: stopToken, marker: inheritedMarker, childOutput }));\nsetInterval(() => {}, 1000);\n`;
		for (const name of ["gajaeway-gateway", "gajaeway-slack", "gajaeway-discord", "gajaeway-telegram"]) {
			await writeFile(join(binDir, name), roleScript, { mode: 0o755 });
		}
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		for (const adapter of ["slack", "discord", "telegram"]) {
			await writeFile(join(home, `adapter-${adapter}.json`), "{}");
		}
		let probes = 0;
		const up = await runUp(["--bin-dir", binDir], {
			home,
			cwd: home,
			skipSetup: true,
			skipSpawn: true,
			brokerSettleMs: 0,
			pollIntervalMs: 5,
			timeoutMs: 5_000,
			log: () => {},
			probeGateway: async () => ++probes >= 2,
			openProcessOwnershipHandle: () => undefined,
		});
		expect(up.alreadyRunning).toBe(false);
		const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
			processes: Array<{ role: string; pid: number; stopControl?: { socketPath: string; token: string } }>;
		};
		expect(saved.processes.map((proc) => proc.role).sort()).toEqual([
			"adapter-discord",
			"adapter-slack",
			"adapter-telegram",
			"broker",
			"daemon",
		]);
		const controls = saved.processes.map((proc) => proc.stopControl);
		expect(controls.every((control) => control !== undefined)).toBe(true);
		expect(new Set(controls.map((control) => control?.token)).size).toBe(5);
		expect(new Set(controls.map((control) => control?.socketPath)).size).toBe(5);
		let leakFiles: string[] = [];
		const leakDeadline = Date.now() + 5_000;
		while (Date.now() < leakDeadline) {
			leakFiles = (await readdir(home)).filter((name) => name.startsWith("leak-") && name.endsWith(".json"));
			if (leakFiles.length === 5) break;
			await Bun.sleep(10);
		}
		expect(leakFiles).toHaveLength(5);
		for (const file of leakFiles) {
			const leak = JSON.parse(await readFile(join(home, file), "utf8")) as {
				token: string;
				marker: string;
				childOutput: string;
			};
			expect(leak.token.length).toBeGreaterThan(0);
			expect(leak.marker).not.toContain(leak.token);
			const childEnv = JSON.parse(leak.childOutput) as Record<string, string | undefined>;
			expect(childEnv[UP_STOP_DIRECTORY_ENV]).toBeUndefined();
			expect(childEnv[UP_STOP_TOKEN_ENV]).toBeUndefined();
			expect(leak.childOutput).not.toContain(leak.token);
			const decoded = JSON.parse(Buffer.from(leak.marker, "base64url").toString("utf8")) as {
				stopEndpoint?: object;
			};
			expect(decoded.stopEndpoint).toEqual({ directory: expect.any(String) });
			expect(Object.keys(decoded.stopEndpoint ?? {})).toEqual(["directory"]);
		}
		try {
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				openProcessOwnershipHandle: () => undefined,
				pollIntervalMs: 5,
				stopTimeoutMs: 5_000,
			});
			expect(res.retainedPids).toEqual([]);
			expect(res.stoppedPids.map((proc) => proc.role).sort()).toEqual([
				"adapter-discord",
				"adapter-slack",
				"adapter-telegram",
				"broker",
				"daemon",
			]);
			await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			for (const proc of saved.processes) {
				try {
					process.kill(proc.pid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
		}
	}, 20_000);

	test("down ignores a reused PID record even when it carries stop control", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-reused-"));
		tempDirs.push(home);
		const socketPath = join(home, "stale-stop.sock");
		let contacted = 0;
		const server = createServer((socket) => {
			contacted++;
			socket.end('{"ok":true,"pid":94_301}\n');
		});
		await new Promise<void>((resolve, reject) => {
			server.once("error", reject);
			server.listen(socketPath, resolve);
		});
		try {
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "adapter-reused",
							pid: 94_301,
							cmd: "/bin/gajaeway-adapter",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "seam:old-instance",
							stopControl: { socketPath, token: "reused-token" },
						},
					],
				}),
			);
			const res = await runDown({
				home,
				log: () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				verifyProcess: () => false,
				openProcessOwnershipHandle: () => undefined,
			});
			expect(res.stoppedPids).toEqual([]);
			expect(res.retainedPids).toEqual([]);
			expect(contacted).toBe(0);
			await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			await new Promise<void>((resolve) => server.close(() => resolve()));
		}
	});

	test("down stops only live tracked roles in a partial stack and drops stale ones", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-partial-"));
		tempDirs.push(home);
		const makeServer = async (name: string, pid: number, onStop: () => void) => {
			const socketPath = join(home, `${name}.sock`);
			const server = createServer((socket) => {
				socket.setEncoding("utf8");
				let buffer = "";
				socket.on("data", (chunk: string) => {
					buffer += chunk;
					const newline = buffer.indexOf("\n");
					if (newline < 0) return;
					const request = JSON.parse(buffer.slice(0, newline)) as { op?: string };
					if (request.op === "stop") onStop();
					socket.end(`${JSON.stringify({ ok: true, pid })}\n`);
				});
			});
			await new Promise<void>((resolve, reject) => {
				server.once("error", reject);
				server.listen(socketPath, resolve);
			});
			return { socketPath, server };
		};
		const alive = new Set([94_401, 94_402]);
		const daemonServer = await makeServer("daemon", 94_401, () => alive.delete(94_401));
		const brokerServer = await makeServer("broker", 94_402, () => alive.delete(94_402));
		try {
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
			const record = (role: string, pid: number, identity: string, socketPath: string, token: string) => ({
				role,
				pid,
				cmd: `gajaeway-${role}`,
				startedAt: "2026-12-30T00:00:00Z",
				startIdentity: identity,
				stopControl: { socketPath, token },
			});
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						record("daemon", 94_401, "seam:daemon", daemonServer.socketPath, "daemon-token"),
						record("broker", 94_402, "seam:broker", brokerServer.socketPath, "broker-token"),
						record("adapter-slack", 94_403, "seam:stale", join(home, "missing.sock"), "stale-token"),
					],
				}),
			);
			const res = await runDown({
				home,
				log: () => {},
				sleep: async () => {},
				probeGateway: async () => false,
				shutdownGateway: async () => false,
				verifyProcess: (proc) => alive.has(proc.pid),
				openProcessOwnershipHandle: () => undefined,
				stopTimeoutMs: 1_000,
				pollIntervalMs: 5,
			});
			expect(res.stoppedPids.map((proc) => proc.role)).toEqual(["daemon", "broker"]);
			expect(res.retainedPids).toEqual([]);
			await expect(readFile(join(home, "up-pids.json"))).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			await Promise.all([
				new Promise<void>((resolve) => daemonServer.server.close(() => resolve())),
				new Promise<void>((resolve) => brokerServer.server.close(() => resolve())),
			]);
		}
	});

	test("down fails closed without stopping anything when a stop endpoint is hung", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-hung-"));
		tempDirs.push(home);
		const socketPath = join(home, "hung.sock");
		const connections: Array<import("node:net").Socket> = [];
		const server = createServer((socket) => {
			connections.push(socket);
			// Accept the connection and never answer, simulating a stalled event loop.
		});
		await new Promise<void>((resolve, reject) => {
			server.once("error", reject);
			server.listen(socketPath, resolve);
		});
		try {
			const socket = join(home, "gateway.sock");
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({ schemaVersion: 1, engine: "agy", socketPath: socket }),
			);
			await writeFile(
				join(home, "up-pids.json"),
				JSON.stringify({
					processes: [
						{
							role: "daemon",
							pid: 94_501,
							cmd: "gajaeway-gateway",
							startedAt: "2026-12-30T00:00:00Z",
							startIdentity: "seam:hung",
							socket,
							stopControl: { socketPath, token: "hung-token" },
						},
					],
				}),
			);
			let shutdownCalls = 0;
			await expect(
				runDown({
					home,
					log: () => {},
					probeGateway: async () => false,
					shutdownGateway: async () => {
						shutdownCalls++;
						return true;
					},
					verifyProcess: () => true,
					openProcessOwnershipHandle: () => undefined,
					stopControlTimeoutMs: 50,
				}),
			).rejects.toThrow(/ownership stop control at .* did not confirm \(timeout\); refusing to signal by PID/);
			expect(shutdownCalls).toBe(0);
			const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8")) as {
				processes: Array<{ pid: number }>;
			};
			expect(saved.processes.map((proc) => proc.pid)).toEqual([94_501]);
		} finally {
			for (const socket of connections) socket.destroy();
			await new Promise<void>((resolve) => server.close(() => resolve()));
		}
	});

	test("up rejects a control-enabled launch when the role never installs its stop endpoint", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-missing-"));
		const binDir = await mkdtemp(join(tmpdir(), "gajaeway-up-stop-missing-bin-"));
		tempDirs.push(home, binDir);
		const script = `#!${process.execPath}\nsetInterval(() => {}, 1000);\n`;
		await writeFile(join(binDir, "gajaeway-gateway"), script, { mode: 0o755 });
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
		try {
			await expect(
				runUp(["--bin-dir", binDir], {
					home,
					cwd: home,
					skipSetup: true,
					skipSpawn: true,
					brokerSettleMs: 0,
					pollIntervalMs: 5,
					timeoutMs: 300,
					log: () => {},
					probeGateway: async () => false,
					openProcessOwnershipHandle: () => undefined,
				}),
			).rejects.toThrow(/ownership stop control did not become ready/);
		} finally {
			const saved = JSON.parse(await readFile(join(home, "up-pids.json"), "utf8").catch(() => "{}")) as {
				processes?: Array<{ pid: number }>;
			};
			for (const proc of saved.processes ?? []) {
				try {
					process.kill(proc.pid, "SIGKILL");
				} catch {
					// Already exited.
				}
			}
		}
	});
});
