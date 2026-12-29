import { afterEach, expect, test } from "bun:test";
import {
	chmodSync,
	copyFileSync,
	existsSync,
	linkSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	realpathSync,
	rmSync,
	statSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const installScript = fileURLToPath(new URL("../../../scripts/install.sh", import.meta.url));
const tempDirs: string[] = [];

function tempDir(prefix: string): string {
	const dir = mkdtempSync(join(tmpdir(), `gajaeway-${prefix}-`));
	tempDirs.push(dir);
	return dir;
}

afterEach(() => {
	for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function writeStub(dir: string, name: string, body: string): void {
	const path = join(dir, name);
	writeFileSync(path, body);
	chmodSync(path, 0o755);
}

function hostSleepBinary(): string {
	for (const candidate of ["/bin/sleep", "/usr/bin/sleep"]) {
		if (existsSync(candidate)) return realpathSync(candidate);
	}
	const resolved = Bun.which("sleep");
	if (resolved === undefined) throw new Error("sleep binary not found");
	return realpathSync(resolved);
}

/** Fake uname/curl so the installer downloads a local tarball on every platform. */
function setupStubs(root: string): string {
	const stubDir = join(root, "stubs");
	mkdirSync(stubDir);
	writeStub(stubDir, "uname", `#!/bin/sh\ncase "$1" in\n\t-m) echo x86_64 ;;\n\t*) echo Linux ;;\nesac\n`);
	writeStub(
		stubDir,
		"curl",
		[
			"#!/bin/sh",
			'out=""',
			'while [ "$#" -gt 0 ]; do',
			'\tif [ "$1" = "-o" ]; then',
			'\t\tout="$2"',
			"\t\tshift 2",
			"\telse",
			"\t\tshift",
			"\tfi",
			"done",
			'cp "$GAJAEWAY_TEST_ARCHIVE" "$out"',
			"",
		].join("\n"),
	);
	return stubDir;
}

type ArchiveEntry = string | { readonly copyFrom: string };

function makeReleaseArchive(root: string, label: string, files: Record<string, ArchiveEntry>): string {
	const payload = join(root, `payload-${label}`);
	mkdirSync(payload);
	for (const [name, content] of Object.entries(files)) {
		if (typeof content === "string") writeFileSync(join(payload, name), content);
		else copyFileSync(content.copyFrom, join(payload, name));
	}
	const archive = join(root, `gajaeway-${label}.tar.gz`);
	const result = Bun.spawnSync(["tar", "-czf", archive, "-C", payload, ...Object.keys(files)], {
		stdout: "ignore",
		stderr: "pipe",
	});
	if (result.exitCode !== 0) throw new Error(`tar failed: ${result.stderr.toString()}`);
	return archive;
}

function versionScript(version: string): string {
	return `#!/bin/sh\nif [ "$1" = "--version" ]; then echo "${version}"; else echo installed; fi\n`;
}

function runInstaller(stubDir: string, binDir: string, archive: string) {
	return Bun.spawnSync(["sh", installScript], {
		env: {
			...process.env,
			PATH: `${stubDir}:${process.env.PATH ?? ""}`,
			GAJAEWAY_BIN_DIR: binDir,
			GAJAEWAY_VERSION: "v0.7.1-test",
			GAJAEWAY_TEST_ARCHIVE: archive,
		},
		stdout: "pipe",
		stderr: "pipe",
	});
}

test("install.sh replaces an executing binary through staged fresh inodes", async () => {
	const root = tempDir("install");
	const stubDir = setupStubs(root);
	const binDir = join(root, "bin");
	const sleepBinary = hostSleepBinary();
	const firstArchive = makeReleaseArchive(root, "first", {
		gajaeway: versionScript("v0.7.1-first"),
		"gajaeway-gateway": { copyFrom: sleepBinary },
		"package.json": '{"name":"fixture-first"}\n',
	});

	const initial = runInstaller(stubDir, binDir, firstArchive);
	expect(initial.exitCode, initial.stderr.toString()).toBe(0);

	const oldInodes = new Map<string, number>();
	const oldDir = join(root, "old");
	mkdirSync(oldDir);
	for (const name of ["gajaeway", "gajaeway-gateway", "package.json"]) {
		linkSync(join(binDir, name), join(oldDir, name));
		oldInodes.set(name, statSync(join(binDir, name)).ino);
	}

	const running =
		process.platform === "linux"
			? Bun.spawn([join(binDir, "gajaeway-gateway"), "30"], { stdout: "ignore", stderr: "ignore" })
			: undefined;
	try {
		if (running !== undefined) {
			await Bun.sleep(100);
			expect(running.exitCode).toBeNull();
		}
		const secondArchive = makeReleaseArchive(root, "second", {
			gajaeway: versionScript("v0.7.2-second"),
			"gajaeway-gateway": { copyFrom: sleepBinary },
			"package.json": '{"name":"fixture-second"}\n',
		});

		const reinstall = runInstaller(stubDir, binDir, secondArchive);
		expect(reinstall.exitCode, reinstall.stderr.toString()).toBe(0);

		for (const name of ["gajaeway", "gajaeway-gateway", "package.json"]) {
			expect(statSync(join(binDir, name)).ino).not.toBe(oldInodes.get(name));
		}
		expect(readFileSync(join(binDir, "gajaeway"), "utf8")).toContain("v0.7.2-second");
		expect(readFileSync(join(binDir, "package.json"), "utf8")).toContain("fixture-second");
		expect(statSync(join(binDir, "gajaeway")).mode & 0o777).toBe(0o755);
		expect(statSync(join(binDir, "gajaeway-gateway")).mode & 0o777).toBe(0o755);
		expect(readdirSync(binDir).filter((name) => name.startsWith(".gajaeway-install-"))).toEqual([]);
		// The staged swap must not mutate the old inode in place.
		expect(readFileSync(join(oldDir, "gajaeway"), "utf8")).toContain("v0.7.1-first");
		expect(readFileSync(join(oldDir, "package.json"), "utf8")).toContain("fixture-first");
	} finally {
		if (running !== undefined) {
			running.kill();
			await running.exited;
		}
	}
});

test("install.sh cleans its staging directory when a rename fails", () => {
	const root = tempDir("install-failure");
	const stubDir = setupStubs(root);
	const realMv = Bun.which("mv") ?? "/bin/mv";
	writeStub(
		stubDir,
		"mv",
		[
			"#!/bin/sh",
			"for last; do :; done",
			'case "$last" in',
			'\t*/gajaeway-gateway) echo "simulated mv failure" >&2; exit 1 ;;',
			"esac",
			`exec "${realMv}" "$@"`,
			"",
		].join("\n"),
	);
	const binDir = join(root, "bin");
	const archive = makeReleaseArchive(root, "failure", {
		gajaeway: versionScript("v0.7.1-failure"),
		"gajaeway-gateway": versionScript("v0.7.1-failure"),
		"package.json": '{"name":"fixture-failure"}\n',
	});

	const result = runInstaller(stubDir, binDir, archive);
	expect(result.exitCode).not.toBe(0);
	expect(result.stderr.toString()).toContain("simulated mv failure");
	expect(existsSync(join(binDir, "gajaeway-gateway"))).toBe(false);
	expect(readdirSync(binDir).filter((name) => name.startsWith(".gajaeway-install-"))).toEqual([]);
});
