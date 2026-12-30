import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ROOT = new URL("../../../", import.meta.url);
const AUTOLOAD_FLAGS = ["--no-compile-autoload-dotenv", "--no-compile-autoload-bunfig"];

function read(path: string): string {
	return readFileSync(new URL(path, ROOT), "utf8");
}

test("every shipped compiled binary disables dotenv and bunfig autoloading", () => {
	const pkg = JSON.parse(read("package.json")) as { scripts?: { build?: string } };
	const buildScript = pkg.scripts?.build;
	expect(buildScript).toBeDefined();
	const compileCommands = (buildScript ?? "")
		.split("&&")
		.map((segment) => segment.trim())
		.filter((segment) => segment.includes("bun build --compile"));
	expect(compileCommands).toHaveLength(6);
	for (const command of compileCommands) {
		for (const flag of AUTOLOAD_FLAGS) expect(command).toContain(flag);
	}
	for (const outfile of [
		"dist/gajaeway-gateway",
		"dist/gajaeway-discord",
		"dist/gajaeway-telegram",
		"dist/gajaeway-slack",
		"dist/gajaeway-admin",
		"dist/gajaeway",
	])
		expect(buildScript).toContain(`--outfile ${outfile}`);
});

test("release workflow and Docker build inherit the hardened compile command", () => {
	for (const path of [".github/workflows/release.yml", "Dockerfile"]) {
		const contents = read(path);
		expect(contents).toContain("bun run build");
		const directCompile = contents
			.split("\n")
			.filter((line) => !line.trim().startsWith("#") && line.includes("bun build --compile"));
		expect(directCompile).toEqual([]);
	}
});

test("a compiled binary built with the flags ignores a project .env GAJAEWAY_HOME", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-compile-autoload-"));
	try {
		const dotenvHome = join(dir, "dotenv-home");
		const entry = join(dir, "entry.ts");
		const outfile = join(dir, "probe");
		await writeFile(entry, 'console.log(process.env.GAJAEWAY_HOME ?? "unset");\n');
		await writeFile(join(dir, ".env"), `GAJAEWAY_HOME=${dotenvHome}\n`);
		const build = Bun.spawnSync(
			[process.execPath, "build", "--compile", ...AUTOLOAD_FLAGS, entry, "--outfile", outfile],
			{ cwd: dir },
		);
		expect(build.exitCode).toBe(0);
		const run = Bun.spawnSync([outfile], {
			cwd: dir,
			env: { HOME: dir, PATH: process.env.PATH ?? "" },
		});
		expect(run.exitCode).toBe(0);
		expect(run.stdout.toString().trim()).toBe("unset");
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
}, 60_000);
