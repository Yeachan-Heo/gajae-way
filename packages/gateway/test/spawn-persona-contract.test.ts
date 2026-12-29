import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runSpawn } from "../../cli/src/spawn";
import { PersonaLoader } from "../src/persona/persona";

function isolatedEnv(home: string): NodeJS.ProcessEnv {
	return {
		...process.env,
		HOME: home,
		GAJAEWAY_HOME: home,
		USER: "Owner",
		USERNAME: "Owner",
	};
}

async function makeRepo(dir: string): Promise<void> {
	await mkdir(join(dir, ".git"), { recursive: true });
}

function successCommand(remote: Record<string, string>) {
	return async (argv: readonly string[]) => {
		const joined = argv.join(" ");
		if (joined.includes("config --global --get user.name")) return { exitCode: 0, stdout: "Owner\n" };
		if (joined.includes("config --global --get user.email")) return { exitCode: 0, stdout: "owner@example.com\n" };
		if (joined.includes("config --get")) return { exitCode: 1, stdout: "" };
		if (argv[0] === "which") return { exitCode: 1, stdout: "" };
		for (const [path, payload] of Object.entries(remote)) {
			if (!joined.includes(path)) continue;
			const line = payload.split("\n");
			if (joined.includes("remote get-url")) return { exitCode: 0, stdout: `${line[0] ?? ""}\n` };
			if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: `${line[1] ?? ""}\n` };
			if (joined.includes("log ")) return { exitCode: 0, stdout: `${line[2] ?? "1798000000"}\n` };
		}
		return { exitCode: 1, stdout: "" };
	};
}

test("persona system preamble omits long emoji repository paths after spawn", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-spawn-deep-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-deep-home-"));
	try {
		const deep = join(root, "😀".repeat(45), "😎".repeat(45), "repo");
		await makeRepo(deep);
		const slug = `${"a".repeat(150)}/${"b".repeat(150)}`;
		const res = await runSpawn(["--scan-dir", deep, "--lang", "en"], {
			home,
			env: isolatedEnv(home),
			runCommand: successCommand({ [deep]: `git@github.com:${slug}.git\nmain\n1798000000` }),
			log: () => {},
		});
		expect(res.profile.repos[0]?.path).toBe(deep);
		expect(await new PersonaLoader(home).systemPreamble()).not.toContain("😀");
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});

test("spawn-plan.json is not loaded into the persona system preamble", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-spawn-plan-"));
	const home = await mkdtemp(join(tmpdir(), "gajaeway-spawn-plan-home-"));
	try {
		const repo = join(root, "spawn-plan marker secret");
		await makeRepo(repo);
		const res = await runSpawn(["--scan-dir", repo, "--lang", "en"], {
			home,
			env: isolatedEnv(home),
			runCommand: successCommand({ [repo]: "\n\n1798000000" }),
			log: () => {},
		});
		expect(res.profile.repos[0]?.path).toBe(repo);
		expect(await readFile(join(home, "workspace/spawn-plan.json"), "utf8")).toContain(repo);
		const preamble = await new PersonaLoader(home).systemPreamble();
		expect(preamble).not.toContain("spawn-plan marker secret");
		expect(preamble).not.toContain("generatedAt");
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(home, { recursive: true, force: true });
	}
});
