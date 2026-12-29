import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SetupError } from "../src/setup";
import { parseGitHubSlug, parseSpawnArgs, runSpawn } from "../src/spawn";

describe("gajaeway spawn", () => {
	const tempDirs: string[] = [];

	afterEach(async () => {
		while (tempDirs.length > 0) {
			const dir = tempDirs.pop();
			if (dir) await rm(dir, { recursive: true, force: true });
		}
	});

	test("parses spawn CLI arguments and rejects invalid options", () => {
		expect(parseSpawnArgs(["--name", "웨이가재", "--lang", "ko", "--dry-run", "--json"])).toEqual({
			scanDirs: [],
			employeeName: "웨이가재",
			lang: "ko",
			dryRun: true,
			force: false,
			json: true,
		});
		expect(() => parseSpawnArgs(["--lang", "fr"])).toThrow(SetupError);
		expect(() => parseSpawnArgs(["--unknown"])).toThrow(SetupError);
	});

	test("parses GitHub owner/repo slugs from SSH and HTTPS remotes", () => {
		expect(parseGitHubSlug("git@github.com:Yeachan-Heo/gajae-way.git")).toBe("Yeachan-Heo/gajae-way");
		expect(parseGitHubSlug("https://github.com/Yeachan-Heo/gajae-way.git")).toBe("Yeachan-Heo/gajae-way");
		expect(parseGitHubSlug("https://gitlab.com/org/repo.git")).toBeUndefined();
	});

	test("scans local git repos, infers employee role, writes SOUL/USER/AGENTS/spawn-plan, and preserves existing persona files without --force", async () => {
		const workspaceRoot = await mkdtemp(join(tmpdir(), "gajaeway-spawn-repos-"));
		const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-home-"));
		tempDirs.push(workspaceRoot, home);

		const repoA = join(workspaceRoot, "gajae-way");
		const repoB = join(workspaceRoot, "openinstinct");
		await mkdir(join(repoA, ".git"), { recursive: true });
		await mkdir(join(repoA, ".github/workflows"), { recursive: true });
		await writeFile(join(repoA, "package.json"), "{}");
		await writeFile(join(repoA, "bun.lock"), "{}");
		await writeFile(join(repoA, "tsconfig.json"), "{}");
		await writeFile(join(repoA, "AGENTS.md"), "# rules\n");
		// Put a sensitive .env file that must NEVER be read or copied into generated docs
		await writeFile(join(repoA, ".env"), "SUPER_SECRET_KEY=do-not-leak-me-12345\n");

		await mkdir(join(repoB, ".git"), { recursive: true });
		await writeFile(join(repoB, "Cargo.toml"), "[package]\n");

		const runCommand = async (argv: readonly string[]) => {
			const joined = argv.join(" ");
			if (joined === "git config --get user.name") return { exitCode: 0, stdout: "Yeachan Heo\n" };
			if (joined === "git config --get user.email") return { exitCode: 0, stdout: "yeachan@example.com\n" };
			if (joined === "which agy") return { exitCode: 0, stdout: "/usr/local/bin/agy\n" };
			if (joined === "which claude") return { exitCode: 0, stdout: "/usr/local/bin/claude\n" };
			if (joined.startsWith("which ")) return { exitCode: 1, stdout: "" };
			if (joined.includes(repoA)) {
				if (joined.includes("remote get-url"))
					return { exitCode: 0, stdout: "git@github.com:Yeachan-Heo/gajae-way.git\n" };
				if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: "dev\n" };
				if (joined.includes("log -n 5")) return { exitCode: 0, stdout: "1798500000\tfeat: add agy engine\n" };
				if (joined.includes("status --porcelain")) return { exitCode: 0, stdout: " M README.md\n" };
			}
			if (joined.includes(repoB)) {
				if (joined.includes("remote get-url"))
					return { exitCode: 0, stdout: "https://github.com/Yeachan-Heo/openinstinct\n" };
				if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: "main\n" };
				if (joined.includes("log -n 5")) return { exitCode: 0, stdout: "1798400000\tfeat: rust core\n" };
				if (joined.includes("status --porcelain")) return { exitCode: 0, stdout: "" };
			}
			return { exitCode: 1, stdout: "" };
		};

		// 1. Dry-run creates no files
		const dryLogs: string[] = [];
		const dry = await runSpawn(["--scan-dir", workspaceRoot, "--lang", "ko", "--dry-run"], {
			home,
			runCommand,
			log: (line) => dryLogs.push(line),
		});
		expect(dry.dryRun).toBe(true);
		expect(dry.written).toEqual([]);
		expect(dry.profile.repos.map((r) => r.name)).toEqual(["gajae-way", "openinstinct"]);
		expect(dry.profile.detectedRuntimes).toEqual(["agy", "claude"]);
		expect(dryLogs.join("\n")).toContain("Yeachan Heo");
		expect(dryLogs.join("\n")).not.toContain("do-not-leak-me-12345");

		// 2. Real spawn writes SOUL.md, USER.md, AGENTS.md, spawn-plan.json
		const live = await runSpawn(["--scan-dir", workspaceRoot, "--name", "웨이가재", "--lang", "ko"], {
			home,
			runCommand,
			log: () => {},
		});
		expect(live.written).toHaveLength(4);
		const soul = await readFile(join(home, "workspace/SOUL.md"), "utf8");
		const userMd = await readFile(join(home, "workspace/USER.md"), "utf8");
		const agentsMd = await readFile(join(home, "workspace/AGENTS.md"), "utf8");
		expect(soul).toContain("웨이가재");
		expect(userMd).toContain("Yeachan Heo");
		expect(userMd).toContain("gajae-way");
		expect(userMd).toContain("Bun/TypeScript");
		expect(userMd).not.toContain("do-not-leak-me-12345");
		expect(agentsMd).toContain("AGENTS.md");

		// 3. Re-running without --force preserves customized SOUL.md
		await writeFile(join(home, "workspace/SOUL.md"), "# Custom Soul\n");
		const second = await runSpawn(["--scan-dir", workspaceRoot, "--lang", "ko"], {
			home,
			runCommand,
			log: () => {},
		});
		expect(second.skipped).toContain(join(home, "workspace/SOUL.md"));
		expect(await readFile(join(home, "workspace/SOUL.md"), "utf8")).toBe("# Custom Soul\n");

		// 4. Re-running with --force overwrites SOUL.md
		const forced = await runSpawn(["--scan-dir", workspaceRoot, "--name", "새가재", "--lang", "ko", "--force"], {
			home,
			runCommand,
			log: () => {},
		});
		expect(forced.skipped).toEqual([]);
		expect(await readFile(join(home, "workspace/SOUL.md"), "utf8")).toContain("새가재");
	});

	test("preserves existing persona files when reading them fails without --force", async () => {
		const workspaceRoot = await mkdtemp(join(tmpdir(), "gajaeway-spawn-repos-perm-"));
		const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-home-perm-"));
		tempDirs.push(workspaceRoot, home);

		const workspaceDir = join(home, "workspace");
		const soulPath = join(workspaceDir, "SOUL.md");
		await mkdir(workspaceDir, { recursive: true });
		await writeFile(soulPath, "# Protected Custom Soul\n", "utf8");
		await chmod(soulPath, 0o000);

		const runCommand = async () => ({ exitCode: 1, stdout: "" });
		try {
			const res = await runSpawn(["--scan-dir", workspaceRoot, "--name", "가재"], {
				home,
				runCommand,
				log: () => {},
			});
			expect(res.skipped).toContain(soulPath);
			expect(res.written).not.toContain(soulPath);
		} finally {
			await chmod(soulPath, 0o600);
		}
		expect(await readFile(soulPath, "utf8")).toBe("# Protected Custom Soul\n");
	});
});
