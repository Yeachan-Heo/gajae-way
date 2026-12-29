import { describe, expect, test } from "bun:test";
import {
	chmod,
	copyFile,
	link,
	mkdir,
	mkdtemp,
	readdir,
	readFile,
	readlink,
	realpath,
	rm,
	stat,
	writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout, leaseHeld } from "@gajae-gateway/home";

import pkg from "../package.json";
import { main } from "../src/main";
import {
	type AssetDownloader,
	CORE_BINARIES,
	defaultFetchLatestRelease,
	isNewer,
	KNOWN_BINARIES,
	parseUpdateArgs,
	type ReleaseFetcher,
	type ReleaseInfo,
	type RunUpdateOptions,
	releaseAssetName,
	releaseLookupHeaders,
	releaseRepo,
	releaseVersion,
	renderUpdate,
	resolveBinDir,
	runUpdate,
	selectReleaseAsset,
	UPDATE_USAGE,
	type UpdateDeps,
} from "../src/update";

const PINNED_GJC = "0.22.0";

async function homeWithConfig(): Promise<string> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-update-home-"));
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }), "utf8");
	return home;
}

const gjcInstallRunner: NonNullable<UpdateDeps["gjcInstallRunner"]> = async (command, cwd) => {
	if (command[0] === "bun") {
		const bin = join(cwd, "node_modules", ".bin");
		await mkdir(bin, { recursive: true });
		await writeFile(join(bin, "gjc"), "test gjc executable");
		return { exitCode: 0, stdout: "", stderr: "" };
	}
	const manifest = JSON.parse(await readFile(join(cwd, "package.json"), "utf8")) as {
		dependencies: { "gajae-code": string };
	};
	return { exitCode: 0, stdout: `gjc/${manifest.dependencies["gajae-code"]}`, stderr: "" };
};

function serviceOptions(
	home: string,
	write: NonNullable<UpdateDeps["serviceOptions"]>["writeFile"] = async () => {},
): NonNullable<UpdateDeps["serviceOptions"]> {
	return {
		unitDir: join(home, "units"),
		launchAgentsDir: join(home, "agents"),
		loginPathRunner: async () => "/usr/bin:/bin",
		writeFile: write,
	};
}
const DARWIN_ASSET = "gajaeway-darwin-arm64.tar.gz";

function release(tag: string, assetNames: readonly string[]): ReleaseInfo {
	return {
		tag,
		assets: assetNames.map((name) => ({ name, url: `https://example.com/releases/${tag}/${name}` })),
	};
}

/** A staged binary the size checks accept; the bytes identify it in assertions. */
async function stagedBinary(dir: string, name: string, marker: string): Promise<void> {
	await writeFile(join(dir, name), `${marker}\n${"x".repeat(1_100_000)}`);
}

const noBytes: AssetDownloader = async () => new Uint8Array(0);

/** Stages the given binaries the way a real tarball extraction would. */
function extractorFor(
	binaries: readonly { name: string; marker: string }[],
	gjcVersion = PINNED_GJC,
): UpdateDeps["extractTarball"] {
	return async (_tarball, intoDir) => {
		await writeFile(join(intoDir, "package.json"), JSON.stringify({ gjc: { version: gjcVersion } }), "utf8");
		for (const binary of binaries) await stagedBinary(intoDir, binary.name, binary.marker);
	};
}

interface Recording {
	readonly downloads: string[];
	readonly restarts: string[];
}

function recorder(): Recording {
	const downloads: string[] = [];
	const restarts: string[] = [];
	return { downloads, restarts };
}

describe("update arguments", () => {
	test("defaults to a real update with restarts", () => {
		expect(parseUpdateArgs([])).toEqual({ check: false, force: false, noRestart: false });
	});

	test("accepts every documented flag", () => {
		expect(parseUpdateArgs(["--check", "--force", "--no-restart", "--bin-dir", "/opt/gajaeway"])).toEqual({
			check: true,
			force: true,
			noRestart: true,
			binDir: "/opt/gajaeway",
		});
	});

	test("refuses unknown flags and empty --bin-dir values with the usage", () => {
		expect(() => parseUpdateArgs(["--wat"])).toThrow(UPDATE_USAGE);
		expect(() => parseUpdateArgs(["--wat"])).toThrow("unknown option: --wat");
		expect(() => parseUpdateArgs(["--bin-dir"])).toThrow("--bin-dir expects a non-empty DIR");
		expect(() => parseUpdateArgs(["--bin-dir", "--check"])).toThrow("--bin-dir expects a non-empty DIR");
	});
});

describe("update release metadata", () => {
	test("accepts v-prefixed, plain, and prerelease tags; refuses anything else", () => {
		expect(releaseVersion("v0.1.2")).toBe("0.1.2");
		expect(releaseVersion("0.1.2")).toBe("0.1.2");
		expect(releaseVersion("v1.2.3-rc.1")).toBe("1.2.3-rc.1");
		expect(releaseVersion("v0.1")).toBeUndefined();
		expect(releaseVersion("release-2026")).toBeUndefined();
	});

	test("selects this platform's tarball and nothing else", () => {
		expect(releaseAssetName("darwin", "arm64")).toBe(DARWIN_ASSET);
		const info = release("v0.2.0", ["gajaeway-linux-x64.tar.gz", DARWIN_ASSET]);
		expect(selectReleaseAsset(info, DARWIN_ASSET)?.name).toBe(DARWIN_ASSET);
		expect(selectReleaseAsset(info, "gajaeway-win32-x64.tar.gz")).toBeUndefined();
	});

	test("only a strictly newer release counts", () => {
		expect(isNewer("0.1.2", "0.1.3")).toBe(true);
		expect(isNewer("0.1.2", "0.1.2")).toBe(false);
		expect(isNewer("0.1.3", "0.1.2")).toBe(false);
		expect(isNewer("0.1.3", "0.1.3-rc.1")).toBe(false);
	});

	test("the repo default comes from the package declaration; the env override wins", () => {
		expect(releaseRepo({})).toBe("Yeachan-Heo/gajae-way");
		expect(releaseRepo({ GAJAEWAY_UPDATE_REPO: "VC-Kyeongmin/gajae-way" })).toBe("VC-Kyeongmin/gajae-way");
		expect(releaseRepo({ GAJAEWAY_UPDATE_REPO: "  " })).toBe("Yeachan-Heo/gajae-way");
	});

	test("release lookup headers use GH_TOKEN first, then GITHUB_TOKEN", () => {
		expect(releaseLookupHeaders({})).toEqual({
			Accept: "application/vnd.github+json",
			"X-GitHub-Api-Version": "2022-11-28",
		});
		expect(releaseLookupHeaders({ GH_TOKEN: "  " })).not.toHaveProperty("Authorization");
		expect(releaseLookupHeaders({ GH_TOKEN: "ghu_primary", GITHUB_TOKEN: "ghu_fallback" })).toMatchObject({
			Authorization: "Bearer ghu_primary",
		});
		expect(releaseLookupHeaders({ GITHUB_TOKEN: "ghu_fallback" })).toMatchObject({
			Authorization: "Bearer ghu_fallback",
		});
	});

	test("default release lookup sends auth and API headers and parses the release", async () => {
		let seenUrl: string | undefined;
		let seenHeaders: Record<string, string> | undefined;
		const fetchFn = (async (url: string, init?: RequestInit) => {
			seenUrl = url;
			seenHeaders = init?.headers as Record<string, string>;
			return new Response(
				JSON.stringify({
					tag_name: "v1.2.3",
					assets: [{ name: DARWIN_ASSET, browser_download_url: "https://example.com/asset" }],
				}),
				{ status: 200 },
			);
		}) as unknown as typeof fetch;
		const info = await defaultFetchLatestRelease("Yeachan-Heo/gajae-way", { GITHUB_TOKEN: "ghu_secret" }, fetchFn);
		expect(seenUrl).toBe("https://api.github.com/repos/Yeachan-Heo/gajae-way/releases/latest");
		expect(seenHeaders).toMatchObject({
			Accept: "application/vnd.github+json",
			Authorization: "Bearer ghu_secret",
			"X-GitHub-Api-Version": "2022-11-28",
		});
		expect(info).toEqual({ tag: "v1.2.3", assets: [{ name: DARWIN_ASSET, url: "https://example.com/asset" }] });
	});

	test("rate-limited release lookup explains the token env vars without leaking the token", async () => {
		for (const status of [403, 429]) {
			const fetchFn = (async () => new Response(null, { status })) as unknown as typeof fetch;
			let message = "";
			try {
				await defaultFetchLatestRelease("Yeachan-Heo/gajae-way", { GH_TOKEN: "ghu_top_secret" }, fetchFn);
			} catch (error) {
				message = error instanceof Error ? error.message : String(error);
			}
			expect(message).toContain(`HTTP ${status}`);
			expect(message).toContain("rate limit");
			expect(message).toContain("GH_TOKEN");
			expect(message).toContain("GITHUB_TOKEN");
			expect(message).not.toContain("ghu_top_secret");
		}
	});
});

describe("update bin dir resolution", () => {
	test("a compiled gajaeway binary names its own directory", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-bindir-"));
		try {
			const binary = join(dir, "gajaeway");
			await writeFile(binary, "stub");
			expect(await resolveBinDir(undefined, binary)).toBe(await realpath(dir));
			expect(await resolveBinDir("/elsewhere", binary)).toBe("/elsewhere");
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("an interpreter exec path is not an install", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-bindir-"));
		try {
			const bun = join(dir, "bun");
			await writeFile(bun, "stub");
			expect(await resolveBinDir(undefined, bun)).toBeUndefined();
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});
});

describe("runUpdate", () => {
	async function binDirWith(marker: string, binaries: readonly string[]): Promise<string> {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-bin-"));
		for (const name of binaries) await writeFile(join(dir, name), `old-${name}`);
		if (marker !== "") await writeFile(join(dir, ".gajaeway-release"), `${marker}\n`);
		return dir;
	}

	test("--check against the running package version reads as up to date and touches nothing", async () => {
		const calls = recorder();
		const result = await runUpdate({
			args: { check: true, force: false, noRestart: false },
			home: "/tmp/unused-home",
			deps: {
				fetchLatestRelease: async () => release(`v${pkg.version}`, [DARWIN_ASSET]),
				downloadAsset: async (asset) => {
					calls.downloads.push(asset.name);
					return new Uint8Array(0);
				},
				extractTarball: async () => {
					throw new Error("check must not extract");
				},
				platform: "darwin",
				arch: "arm64",
				execPath: "/usr/local/bin/bun",
			},
		});
		expect(result).toMatchObject({ checkedOnly: true, upToDate: true, installed: [] });
		expect(calls.downloads).toHaveLength(0);
		expect(renderUpdate(result)).toEqual([`up to date: ${pkg.version} (latest release v${pkg.version})`]);
	});

	test("--check with a newer release reports availability using the installed marker", async () => {
		const dir = await binDirWith("0.1.1", []);
		try {
			const result = await runUpdate({
				args: { check: true, force: false, noRestart: false, binDir: dir },
				home: "/tmp/unused-home",
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.current).toBe("0.1.1");
			expect(result.upToDate).toBe(false);
			expect(result.checkedOnly).toBe(true);
			expect(renderUpdate(result)).toEqual(["update available: 0.1.1 → 0.2.0 (release v0.2.0)"]);
			// A check never stages, backs up, or marks anything.
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test.if(process.platform === "linux")("a stale staging link cannot cause ETXTBSY during a live update", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const target = join(dir, "gajaeway-gateway");
		const stale = join(dir, ".update-gajaeway-gateway");
		try {
			await copyFile("/bin/sleep", target);
			await chmod(target, 0o755);
			await link(target, stale);
			const child = Bun.spawn([target, "60"]);
			try {
				const result = await runUpdate({
					args: { check: false, force: false, noRestart: true, binDir: dir },
					home,
					deps: {
						fetchLatestRelease: async () => release("v0.2.0", ["gajaeway-linux-x64.tar.gz"]),
						downloadAsset: noBytes,
						extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: "new" }))),
						gjcInstallRunner,
						serviceRunner: async (command) => {
							expect(command).toEqual(["systemctl", "--user", "daemon-reload"]);
							return 0;
						},
						serviceOptions: serviceOptions(home),
						platform: "linux",
						arch: "x64",
					},
				});
				expect(result.restartSkipped).toBe(true);
				expect(child.exitCode).toBeNull();
				expect((await stat(`/proc/${child.pid}/exe`)).ino).toBe((await stat(stale)).ino);
				expect((await readFile(target, "utf8")).startsWith("new\n")).toBe(true);
				expect((await readdir(dir)).filter((name) => name.startsWith(".update-"))).toEqual([
					".update-gajaeway-gateway",
				]);
			} finally {
				child.kill();
				await child.exited;
			}
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("reclaims stale update staging directories left by interrupted updates", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const legacy = await mkdtemp(join(dir, ".update-"));
		await writeFile(join(legacy, "gajaeway"), "partial");
		const legacyEmpty = await mkdtemp(join(dir, ".update-"));
		const staleMarked = await mkdtemp(join(dir, ".update-swap-"));
		await writeFile(
			join(staleMarked, ".gajaeway-update-staging"),
			JSON.stringify({ home: await realpath(home), token: "previous-update-token" }),
		);
		await writeFile(join(staleMarked, "gajaeway"), "partial");
		const unrelated = join(dir, ".update-notes");
		await mkdir(unrelated);
		await writeFile(join(unrelated, "keep.txt"), "operator notes");
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: true, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.restartSkipped).toBe(true);
			for (const removed of [legacy, legacyEmpty, staleMarked])
				await expect(stat(removed)).rejects.toMatchObject({ code: "ENOENT" });
			expect(await readFile(join(unrelated, "keep.txt"), "utf8")).toBe("operator notes");
			expect((await readdir(dir)).filter((name) => name.startsWith(".update-swap-"))).toEqual([]);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("preserves an active update staging directory owned by another home's held lease", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const otherHome = await homeWithConfig();
		const holder = await acquireLease(otherHome, "update");
		let released = false;
		const active = await mkdtemp(join(dir, ".update-swap-"));
		await writeFile(
			join(active, ".gajaeway-update-staging"),
			JSON.stringify({ home: await realpath(otherHome), token: holder.token }),
		);
		await writeFile(join(active, "gajaeway"), "in-flight");
		const deps: UpdateDeps = {
			fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
			downloadAsset: noBytes,
			extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
			gjcInstallRunner,
			serviceOptions: serviceOptions(home),
			platform: "darwin",
			arch: "arm64",
		};
		try {
			await runUpdate({ args: { check: false, force: false, noRestart: true, binDir: dir }, home, deps });
			expect(await readFile(join(active, "gajaeway"), "utf8")).toBe("in-flight");
			await holder.release();
			released = true;
			await runUpdate({ args: { check: false, force: true, noRestart: true, binDir: dir }, home, deps });
			await expect(stat(active)).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			if (!released) await holder.release();
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
			await rm(otherHome, { recursive: true, force: true });
		}
	});

	test("an install replaces installed binaries, backs them up, marks the release, and queues the restart", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway", "gajaeway-slack"]);
		const previousManifest = JSON.stringify({ gjc: { version: "0.18.8" } });
		await writeFile(join(dir, "package.json"), `${previousManifest}\n`, "utf8");
		const home = await homeWithConfig();
		const calls = recorder();
		const serviceFiles = new Map<string, string>();
		const extractor = extractorFor(KNOWN_BINARIES.map((name) => ({ name, marker: `staged-${name}` })));
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: async (asset) => {
						calls.downloads.push(asset.name);
						return new Uint8Array(0);
					},
					extractTarball: extractor,
					gjcInstallRunner,
					serviceOptions: serviceOptions(home, async (path, contents) => {
						serviceFiles.set(path, contents);
					}),
					queueRestart: async (restartHome, _binDir, trigger) => {
						calls.restarts.push(restartHome);
						expect(trigger).toBe("update");
						expect(await leaseHeld(restartHome, "update")).toBe(false);
						expect(await leaseHeld(restartHome, "services")).toBe(true);
						return { receiptId: "r-1", supervisorPid: 42 };
					},
					platform: "darwin",
					arch: "arm64",
				},
			});
			// Adapters the host never installed stay uninstalled; the core pair is refreshed.
			expect(result.installed).toEqual(["gajaeway", "gajaeway-gateway", "gajaeway-slack"]);
			expect(result.restartQueued).toBe("r-1");
			expect(result.upToDate).toBe(false);
			expect(calls.downloads).toEqual([DARWIN_ASSET]);
			expect(calls.restarts).toEqual([home]);
			expect(await leaseHeld(home, "update")).toBe(false);
			expect(await leaseHeld(home, "services")).toBe(false);
			expect(serviceFiles.has(join(home, "agents", "dev.gajaeway.admin.plist"))).toBe(false);
			for (const name of ["gajaeway", "gajaeway-gateway", "gajaeway-slack"]) {
				const body = await readFile(join(dir, name), "utf8");
				expect(body.startsWith(`staged-${name}\n`)).toBe(true);
				expect((await stat(join(dir, name))).mode & 0o777).toBe(0o755);
			}
			expect(JSON.parse(await readFile(join(dir, "package.json"), "utf8"))).toEqual({
				gjc: { version: PINNED_GJC },
			});
			expect(await readFile(join(dir, ".gajaeway-release"), "utf8")).toBe("0.2.0\n");
			// The gjc version is installed but pin is not flipped until after restart succeeds.
			// Verify the pin still points to the previous version until the restart completes.
			const gjcCurrent = await readlink(homeLayout(home).gjcCurrent).catch(() => undefined);
			expect(gjcCurrent).toBeUndefined();
			const backups = (await readdir(dir)).filter((name) => name.startsWith("backup-0.1.1-"));
			expect(backups).toHaveLength(1);
			for (const name of ["gajaeway", "gajaeway-gateway", "gajaeway-slack"])
				expect(await readFile(join(dir, backups[0], name), "utf8")).toBe(`old-${name}`);
			expect(await readFile(join(dir, backups[0], "package.json"), "utf8")).toBe(`${previousManifest}\n`);
			for (const entry of await readdir(dir)) expect(entry.startsWith(".update-")).toBe(false);
			expect(await readdir(dir)).not.toContain("gajaeway-admin");
			const lines = renderUpdate(result);
			expect(lines[0]).toBe("updated 0.1.1 → 0.2.0 from Yeachan-Heo/gajae-way (v0.2.0)");
			expect(lines[1]).toBe("installed: gajaeway, gajaeway-gateway, gajaeway-slack");
			expect(lines[2]).toBe(`backup: ${join(dir, backups[0])}`);
			expect(lines[3]).toBe("restart: queued r-1 — check with: gajaeway ops restart-stack --status");
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a macOS update defers stale LaunchAgent cleanup to the drained restart stack", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const agentsDir = join(home, "agents");
		const stalePlists = ["dev.gajaeway.admin.plist", "dev.gajaeway.adapter-slack.plist"];
		const serviceCommands: string[][] = [];
		try {
			await mkdir(agentsDir);
			for (const plist of stalePlists) await writeFile(join(agentsDir, plist), "stale LaunchAgent");
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async () => ({ receiptId: "r-1", supervisorPid: 42 }),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.restartQueued).toBe("r-1");
			expect(serviceCommands).toEqual([]);
			const remaining = await readdir(agentsDir);
			for (const plist of stalePlists) expect(remaining).toContain(plist);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("--no-restart replaces binaries without touching the service manager", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const agentsDir = join(home, "agents");
		const serviceCommands: string[][] = [];
		const calls = recorder();
		try {
			await mkdir(agentsDir);
			await writeFile(join(agentsDir, "dev.gajaeway.admin.plist"), "stale LaunchAgent");
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: true, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async (restartHome) => {
						calls.restarts.push(restartHome);
						return { receiptId: "r-1", supervisorPid: 42 };
					},
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.restartSkipped).toBe(true);
			expect(result.restartQueued).toBeUndefined();
			expect(JSON.parse(await readFile(join(dir, "package.json"), "utf8"))).toEqual({
				gjc: { version: PINNED_GJC },
			});
			expect(serviceCommands).toEqual([]);
			expect(await readdir(agentsDir)).toContain("dev.gajaeway.admin.plist");
			expect(calls.restarts).toHaveLength(0);
			expect(renderUpdate(result)).toContain("restart: skipped (--no-restart)");
			expect(renderUpdate(result)).toContain("broker unit installed, not enabled: run gajaeway setup --broker-agent");
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("systemd update writes only configured adapter units and no-start refresh is daemon-reload only", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway", "gajaeway-discord"]);
		const home = await homeWithConfig();
		const unitFiles = new Map<string, string>();
		const serviceCommands: string[][] = [];
		try {
			await mkdir(join(home, "units"));
			await writeFile(join(home, "units", "gajaeway-admin.service"), "stale systemd unit");
			await writeFile(join(home, "adapter-discord.json"), "{}", "utf8");
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: true, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [releaseAssetName("linux", "arm64")]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(
						[
							...CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` })),
							{ name: "gajaeway-discord", marker: "staged-gajaeway-discord" },
						],
						"0.19.2",
					),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home, async (path: string, contents: string) => {
						unitFiles.set(path, contents);
					}),
					serviceRunner: async (command: readonly string[]) => {
						serviceCommands.push([...command]);
						return 0;
					},
					platform: "linux",
					arch: "arm64",
				},
			});
			expect(result.restartSkipped).toBe(true);
			expect(result.brokerNotEnabled).toBe(true);
			expect(renderUpdate(result)).toContain("broker unit installed, not enabled: run gajaeway setup --broker-agent");
			expect(serviceCommands).toEqual([["systemctl", "--user", "daemon-reload"]]);
			expect([...unitFiles.keys()]).toContain(join(home, "units", "gajaeway-broker.service"));
			expect([...unitFiles.keys()]).toContain(join(home, "units", "gajaeway-adapter-discord.service"));
			expect([...unitFiles.keys()]).not.toContain(join(home, "units", "gajaeway-adapter-slack.service"));
			expect(await readdir(join(home, "units"))).toContain("gajaeway-admin.service");
			expect(await readlink(homeLayout(home).gjcCurrent)).toBe("0.19.2");
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a Linux update defers stale unit cleanup to the drained restart stack", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		const unitDir = join(home, "units");
		const serviceCommands: string[][] = [];
		try {
			await mkdir(unitDir);
			await writeFile(join(unitDir, "gajaeway-admin.service"), "stale systemd unit");
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [releaseAssetName("linux", "arm64")]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async () => ({ receiptId: "r-1", supervisorPid: 42 }),
					platform: "linux",
					arch: "arm64",
				},
			});
			expect(result.restartQueued).toBe("r-1");
			expect(serviceCommands).toEqual([
				["systemctl", "--user", "daemon-reload"],
				["systemctl", "--user", "enable", "gajaeway-gateway.service"],
			]);
			expect(await readdir(unitDir)).toContain("gajaeway-admin.service");
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("systemd update enables broker only with its provisioning manifest", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway", "gajaeway-slack"]);
		const home = await homeWithConfig();
		const serviceCommands: string[][] = [];
		try {
			await writeFile(join(home, "adapter-slack.json"), "{}", "utf8");
			const options: RunUpdateOptions = {
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [releaseAssetName("linux", "arm64")]),
					downloadAsset: noBytes,
					extractTarball: extractorFor([
						...CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` })),
						{ name: "gajaeway-slack", marker: "staged-gajaeway-slack" },
					]),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command: readonly string[]) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async (_home: string, _binDir: string, trigger: "update") => {
						expect(trigger).toBe("update");
						return { receiptId: "update-receipt", supervisorPid: 1 };
					},
					platform: "linux",
					arch: "arm64",
				},
			};
			const notProvisioned = await runUpdate(options);
			expect(notProvisioned.brokerNotEnabled).toBe(true);
			expect(renderUpdate(notProvisioned)).toContain(
				"broker unit installed, not enabled: run gajaeway setup --broker-agent",
			);
			expect(serviceCommands[0]).toEqual(["systemctl", "--user", "daemon-reload"]);
			expect(serviceCommands[1]).toEqual([
				"systemctl",
				"--user",
				"enable",
				"gajaeway-gateway.service",
				"gajaeway-adapter-slack.service",
			]);
			await mkdir(join(home, "broker", "provision"), { recursive: true });
			await writeFile(join(home, "broker", "provision", "manifest.json"), "{}", "utf8");
			serviceCommands.length = 0;
			await runUpdate({ ...options, args: { ...options.args, force: true } });
			expect(serviceCommands[1]).toEqual([
				"systemctl",
				"--user",
				"enable",
				"gajaeway-broker.service",
				"gajaeway-gateway.service",
				"gajaeway-adapter-slack.service",
			]);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});
	test("--force reinstalls even when the latest release is already installed", async () => {
		const dir = await binDirWith("0.2.0", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		try {
			const result = await runUpdate({
				args: { check: false, force: true, noRestart: true, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `again-${name}` }))),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.installed).toEqual(["gajaeway", "gajaeway-gateway"]);
			expect((await readFile(join(dir, "gajaeway"), "utf8")).startsWith("again-gajaeway\n")).toBe(true);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("without --force an up-to-date install is a no-op", async () => {
		const dir = await binDirWith("0.2.0", ["gajaeway", "gajaeway-gateway"]);
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home: "/tmp/gajaeway-home",
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: async () => {
						throw new Error("up to date must not download");
					},
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.upToDate).toBe(true);
			expect((await readFile(join(dir, "gajaeway"), "utf8")).startsWith("old-")).toBe(true);
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("a release without this platform's asset is a hard error naming the assets", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway"]);
		try {
			await expect(
				runUpdate({
					args: { check: true, force: false, noRestart: false, binDir: dir },
					home: "/tmp/gajaeway-home",
					deps: {
						fetchLatestRelease: async () => release("v0.2.0", ["gajaeway-linux-x64.tar.gz"]),
						platform: "darwin",
						arch: "arm64",
					},
				}),
			).rejects.toThrow("has no asset gajaeway-darwin-arm64.tar.gz");
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("a tarball missing a core binary is refused", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway"]);
		try {
			await expect(
				runUpdate({
					args: { check: false, force: false, noRestart: false, binDir: dir },
					home: "/tmp/gajaeway-home",
					deps: {
						fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
						downloadAsset: noBytes,
						extractTarball: extractorFor([{ name: "gajaeway", marker: "staged" }]),
						platform: "darwin",
						arch: "arm64",
					},
				}),
			).rejects.toThrow("missing core binaries: gajaeway-gateway");
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("a staging failure releases the update lease", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await mkdtemp(join(tmpdir(), "gajaeway-update-failed-stage-"));
		try {
			await expect(
				runUpdate({
					args: { check: false, force: false, noRestart: false, binDir: dir },
					home,
					deps: {
						fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
						downloadAsset: noBytes,
						extractTarball: async (_tarball, intoDir) => {
							await writeFile(join(intoDir, "gajaeway"), "x");
							await writeFile(join(intoDir, "gajaeway-gateway"), "x");
						},
						platform: "darwin",
						arch: "arm64",
					},
				}),
			).rejects.toThrow("refusing a broken extraction");
			expect(await leaseHeld(home, "update")).toBe(false);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an install without a resolvable bin dir asks for --bin-dir instead of guessing", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-bunpath-"));
		try {
			const bun = join(dir, "bun");
			await writeFile(bun, "stub");
			await expect(
				runUpdate({
					args: { check: false, force: false, noRestart: true },
					home: "/tmp/gajaeway-home",
					deps: {
						fetchLatestRelease: async () => release("v99.0.0", [DARWIN_ASSET]),
						downloadAsset: noBytes,
						extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
						platform: "darwin",
						arch: "arm64",
						execPath: bun,
					},
				}),
			).rejects.toThrow("--bin-dir");
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("an update refuses while the update lease is held", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await mkdtemp(join(tmpdir(), "gajaeway-update-held-"));
		const holder = await acquireLease(home, "update");
		const active = await mkdtemp(join(dir, ".update-swap-"));
		await writeFile(
			join(active, ".gajaeway-update-staging"),
			JSON.stringify({ home: await realpath(home), token: holder.token }),
		);
		try {
			await expect(
				runUpdate({
					args: { check: false, force: false, noRestart: false, binDir: dir },
					home,
					deps: {
						fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
						downloadAsset: async () => {
							throw new Error("a fenced update must not download");
						},
						platform: "darwin",
						arch: "arm64",
					},
				}),
			).rejects.toThrow("another gajaeway update is running (lease_held name=update");
			expect((await readFile(join(dir, "gajaeway"), "utf8")).startsWith("old-")).toBe(true);
			expect((await stat(active)).isDirectory()).toBe(true);
		} finally {
			await holder.release();
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an update defers gjc pin flip until after broker restart (issue #876)", async () => {
		// When restart is queued, the gjc version should be passed to queueRestart
		// so it can be pinned after the broker restarts successfully.
		// This prevents the issue where the pin is flipped but the restart fails,
		// leaving the broker on the old version while the pin points to the new version.
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const previousManifest = JSON.stringify({ gjc: { version: "0.19.0" } });
		await writeFile(join(dir, "package.json"), `${previousManifest}\n`, "utf8");
		const home = await homeWithConfig();
		const newGjcVersion = "0.21.0";
		let receivedGjcVersion: string | undefined;
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: async () => new Uint8Array(0),
					extractTarball: extractorFor(
						CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` })),
						newGjcVersion,
					),
					gjcInstallRunner,
					serviceOptions: serviceOptions(home),
					queueRestart: async (_home: string, _binDir: string, _trigger: string, gjcVersion?: string) => {
						receivedGjcVersion = gjcVersion;
						return { receiptId: "r-1", supervisorPid: 42 };
					},
					platform: "darwin",
					arch: "arm64",
				},
			});
			// Verify the new gjc version is passed to queueRestart for deferred pin flip
			expect(receivedGjcVersion as string).toBe(newGjcVersion);
			expect(result.restartQueued).toBe("r-1");
			// Pin should NOT be flipped yet (it will be flipped after broker restarts)
			const currentPin = await readlink(homeLayout(home).gjcCurrent).catch(() => undefined);
			expect(currentPin).not.toBe(newGjcVersion);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an agy update skips gjc installation and pin flipping when restarting is skipped", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");
		let gjcRunnerCalls = 0;
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: true, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: async (_tarball, intoDir) => {
						await writeFile(join(intoDir, "package.json"), JSON.stringify({ name: "gajaeway-release" }), "utf8");
						for (const name of CORE_BINARIES) await stagedBinary(intoDir, name, `staged-${name}`);
					},
					gjcInstallRunner: async () => {
						gjcRunnerCalls++;
						throw new Error("agy must not invoke bun install for gjc");
					},
					serviceOptions: serviceOptions(home),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.installed).toEqual(["gajaeway", "gajaeway-gateway"]);
			expect(result.restartSkipped).toBe(true);
			expect(gjcRunnerCalls).toBe(0);
			await expect(stat(homeLayout(home).gjcPrefix)).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an agy update queues the restart without a gjc pin version", async () => {
		const dir = await binDirWith("0.1.1", ["gajaeway", "gajaeway-gateway"]);
		const home = await homeWithConfig();
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");
		let gjcRunnerCalls = 0;
		let receivedGjcVersion: string | undefined = "unset";
		try {
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [DARWIN_ASSET]),
					downloadAsset: noBytes,
					extractTarball: async (_tarball, intoDir) => {
						await writeFile(join(intoDir, "package.json"), JSON.stringify({ name: "gajaeway-release" }), "utf8");
						for (const name of CORE_BINARIES) await stagedBinary(intoDir, name, `staged-${name}`);
					},
					gjcInstallRunner: async () => {
						gjcRunnerCalls++;
						throw new Error("agy must not invoke bun install for gjc");
					},
					serviceOptions: serviceOptions(home),
					queueRestart: async (_home: string, _binDir: string, _trigger: string, gjcVersion?: string) => {
						receivedGjcVersion = gjcVersion;
						return { receiptId: "r-agy", supervisorPid: 42 };
					},
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(result.installed).toEqual(["gajaeway", "gajaeway-gateway"]);
			expect(result.restartQueued).toBe("r-agy");
			expect(gjcRunnerCalls).toBe(0);
			expect(receivedGjcVersion).toBeUndefined();
			await expect(stat(homeLayout(home).gjcPrefix)).rejects.toMatchObject({ code: "ENOENT" });
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});
});

describe("update dispatch through main", () => {
	test("gajaeway update --check prints availability without a gateway socket", async () => {
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => output.push(String(line));
		try {
			await main(["update", "--check"], {
				update: {
					fetchLatestRelease: (async () => release("v99.0.0", [DARWIN_ASSET])) satisfies ReleaseFetcher,
					platform: "darwin",
					arch: "arm64",
					execPath: "/usr/local/bin/bun",
				},
			});
		} finally {
			console.log = originalLog;
		}
		expect(output.join("\n")).toContain("update available:");
	});

	test("an unknown update flag is refused with the usage", async () => {
		const errors: string[] = [];
		const originalError = console.error;
		console.error = (message: unknown) => errors.push(String(message));
		const previousExit = process.exitCode;
		try {
			await main(["update", "--wat"]);
			expect(errors.join("\n")).toContain("unknown option: --wat");
			expect(process.exitCode).toBe(1);
		} finally {
			console.error = originalError;
			process.exitCode = previousExit ?? 0;
		}
	});
	test("the update command exits nonzero when another update owns the lease", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-cli-bin-"));
		const home = await mkdtemp(join(tmpdir(), "gajaeway-update-cli-held-"));
		const previousHome = process.env.GAJAEWAY_HOME;
		const previousExitCode = process.exitCode;
		const originalError = console.error;
		const errors: string[] = [];
		const holder = await acquireLease(home, "update");
		try {
			process.env.GAJAEWAY_HOME = home;
			console.error = (message: unknown) => errors.push(String(message));
			await main(["update", "--bin-dir", dir], {
				update: {
					fetchLatestRelease: async () => release("v99.0.0", [DARWIN_ASSET]),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(process.exitCode).toBe(1);
			expect(errors.join("\n")).toContain("another gajaeway update is running (lease_held name=update");
			expect(await readdir(dir)).toEqual([]);
		} finally {
			console.error = originalError;
			process.exitCode = previousExitCode;
			if (previousHome === undefined) delete process.env.GAJAEWAY_HOME;
			else process.env.GAJAEWAY_HOME = previousHome;
			await holder.release();
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an empty GAJAEWAY_HOME resolves to the same update lease that services repair takes", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-empty-home-"));
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-empty-home-bin-"));
		const saved = { HOME: process.env.HOME, GAJAEWAY_HOME: process.env.GAJAEWAY_HOME };
		const previousCwd = process.cwd();
		const previousExitCode = process.exitCode;
		const originalError = console.error;
		const errors: string[] = [];
		const holder = await acquireLease(join(root, ".gajaeway"), "update");
		try {
			process.chdir(root);
			process.env.HOME = root;
			process.env.GAJAEWAY_HOME = "";
			console.error = (message: unknown) => errors.push(String(message));
			await main(["update", "--bin-dir", dir], {
				update: {
					fetchLatestRelease: async () => release("v99.0.0", [DARWIN_ASSET]),
					platform: "darwin",
					arch: "arm64",
				},
			});
			expect(process.exitCode).toBe(1);
			expect(errors.join("\n")).toContain("another gajaeway update is running (lease_held name=update");
		} finally {
			process.chdir(previousCwd);
			console.error = originalError;
			process.exitCode = previousExitCode;
			for (const [key, value] of Object.entries(saved))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			await holder.release();
			await rm(dir, { recursive: true, force: true });
			await rm(root, { recursive: true, force: true });
		}
	});

	test("an agy attached update enables the broker without the GJC provisioning manifest", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-agy-attached-bin-"));
		for (const name of ["gajaeway", "gajaeway-gateway"]) await writeFile(join(dir, name), `old-${name}`);
		await writeFile(join(dir, ".gajaeway-release"), "0.1.1\n");
		const home = await homeWithConfig();
		const unitDir = join(home, "units");
		const serviceCommands: string[][] = [];
		try {
			await mkdir(unitDir, { recursive: true });
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [releaseAssetName("linux", "arm64")]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async () => ({ receiptId: "r-agy-attached", supervisorPid: 42 }),
					platform: "linux",
					arch: "arm64",
				},
			});
			expect(result.restartQueued).toBe("r-agy-attached");
			expect(result.brokerNotEnabled).toBe(false);
			expect(renderUpdate(result)).not.toContain("setup --broker-agent");
			const enables = serviceCommands.filter((command) => command[2] === "enable");
			expect(enables).toEqual([
				["systemctl", "--user", "enable", "gajaeway-broker.service", "gajaeway-gateway.service"],
			]);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an agy embedded update removes a stale broker unit and never enables it", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-update-agy-bin-"));
		for (const name of ["gajaeway", "gajaeway-gateway"]) await writeFile(join(dir, name), `old-${name}`);
		await writeFile(join(dir, ".gajaeway-release"), "0.1.1\n");
		const home = await homeWithConfig();
		const unitDir = join(home, "units");
		const serviceCommands: string[][] = [];
		try {
			await mkdir(unitDir, { recursive: true });
			await writeFile(join(unitDir, "gajaeway-broker.service"), "stale broker unit", "utf8");
			await mkdir(join(home, "broker", "provision"), { recursive: true });
			await writeFile(join(home, "broker", "provision", "manifest.json"), "{}", "utf8");
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { serverMode: "embedded" } }),
				"utf8",
			);
			const result = await runUpdate({
				args: { check: false, force: false, noRestart: false, binDir: dir },
				home,
				deps: {
					fetchLatestRelease: async () => release("v0.2.0", [releaseAssetName("linux", "arm64")]),
					downloadAsset: noBytes,
					extractTarball: extractorFor(CORE_BINARIES.map((name) => ({ name, marker: `staged-${name}` }))),
					serviceOptions: serviceOptions(home),
					serviceRunner: async (command) => {
						serviceCommands.push([...command]);
						return 0;
					},
					queueRestart: async () => ({ receiptId: "r-agy-embedded", supervisorPid: 42 }),
					platform: "linux",
					arch: "arm64",
				},
			});
			expect(result.restartQueued).toBe("r-agy-embedded");
			expect(result.brokerNotEnabled).toBe(false);
			await expect(stat(join(unitDir, "gajaeway-broker.service"))).rejects.toMatchObject({ code: "ENOENT" });
			expect(serviceCommands).toContainEqual(["systemctl", "--user", "disable", "--now", "gajaeway-broker.service"]);
			const enables = serviceCommands.filter((command) => command[2] === "enable");
			expect(enables).toHaveLength(1);
			expect(enables[0]).toEqual(["systemctl", "--user", "enable", "gajaeway-gateway.service"]);
		} finally {
			await rm(dir, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
		}
	});
});
