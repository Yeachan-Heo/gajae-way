import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { ProtocolError } from "@gajae-gateway/protocol";
import {
	credentialFreeIntegrationUrl,
	integrationProofUrl,
	isSshIntegrationUrl,
	remoteIntegrationUrl,
	runGit,
} from "../src/orchestrator/git-command";
import { hangingStatusRepo, hookPid, pidAlive, untilGone } from "./fixtures/git-hang";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

test("#615: a git command past its deadline is killed with its whole process group and keeps the loop serviced", async () => {
	const { repo, pidFile, cleanup } = await hangingStatusRepo();
	cleanups.push(cleanup);
	let ticks = 0;
	const timer = setInterval(() => ticks++, 10);
	try {
		const startedAt = Date.now();
		const status = runGit(["-C", repo, "status", "--porcelain"], { timeoutMs: 300 });
		const pid = await hookPid(pidFile);
		expect(pidAlive(pid)).toBe(true);
		const error = await status.catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(ProtocolError);
		expect(error).toMatchObject({
			code: "verb_failed",
			detail: { reasonCode: "git_command_timeout", command: "status", timeoutMs: 300 },
		});
		expect(Date.now() - startedAt).toBeLessThan(5_000);
		// The event loop kept running timers while git was stuck.
		expect(ticks).toBeGreaterThan(5);
		// The hook was git's grandchild; it must not outlive the timed-out call.
		expect(await untilGone(pid)).toBe(true);
	} finally {
		clearInterval(timer);
	}
});

test("a successful command that leaves the directory over the aggregate storage cap is rejected", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gjc-git-storage-cap-"));
	cleanups.push(async () => rm(directory, { recursive: true, force: true }));
	await writeFile(join(directory, "pack-1"), Buffer.alloc(300, 1));
	await writeFile(join(directory, "pack-2"), Buffer.alloc(300, 2));
	await expect(
		runGit(["version"], {
			timeoutMs: 10_000,
			storageLimit: { directory, maxBytes: 500 },
		}),
	).rejects.toMatchObject({
		code: "verb_failed",
		detail: { reasonCode: "git_command_storage_limit", command: "version", maxBytes: 500 },
	});
});

test("username-free scp remotes are accepted as provenance and SSH origins", async () => {
	// `vcs.example:project.git` is a supported scp-like remote; URL parsing reads
	// it as a scheme with an empty host, so provenance must use the shared parser.
	for (const remote of ["vcs.example:project.git", "vcs_example:project.git", "git@vcs.example:project.git"]) {
		expect(credentialFreeIntegrationUrl(remote)).toBe(remote);
		expect(await integrationProofUrl(remote)).toBe(remote);
		expect(remoteIntegrationUrl(remote)).toBe(remote);
		expect(isSshIntegrationUrl(remote)).toBe(true);
	}
	// Local checkouts stay non-provenance, and SSH selection stays transport-bound.
	expect(remoteIntegrationUrl("/checkout/project")).toBeUndefined();
	expect(remoteIntegrationUrl("C:project")).toBeUndefined();
	expect(isSshIntegrationUrl("https://vcs.example/project.git")).toBe(false);
	expect(isSshIntegrationUrl("C:project")).toBe(false);
	expect(await integrationProofUrl("https://user@vcs.example/project.git")).toBeUndefined();
});

test("non-local file URLs are rejected instead of bypassing bare-repository validation", async () => {
	const root = await mkdtemp(join(tmpdir(), "gjc-git-file-url-"));
	cleanups.push(async () => rm(root, { recursive: true, force: true }));
	const nonBare = join(root, "non-bare");
	const bare = join(root, "bare.git");
	await mkdir(nonBare);
	await mkdir(bare);
	expect((await runGit(["init", nonBare])).exitCode).toBe(0);
	expect((await runGit(["init", "--bare", bare])).exitCode).toBe(0);

	// Non-local file://authority/path URLs must never fall through to the generic hostname check.
	expect(await integrationProofUrl(`file://remote.example${nonBare}`)).toBeUndefined();
	expect(await integrationProofUrl(`file://remote.example${nonBare}`, { allowMissingLocal: true })).toBeUndefined();
	expect(await integrationProofUrl(`file://remote.example${bare}`)).toBeUndefined();
	expect(await integrationProofUrl(`file://remote.example${bare}`, { allowMissingLocal: true })).toBeUndefined();

	// Canonical local file URLs still undergo bare-repository validation.
	expect(await integrationProofUrl(pathToFileURL(nonBare).href)).toBeUndefined();
	expect(await integrationProofUrl(pathToFileURL(nonBare).href, { allowMissingLocal: true })).toBeUndefined();
	expect(await integrationProofUrl(pathToFileURL(bare).href)).toBe(pathToFileURL(bare).href);
	expect(await integrationProofUrl(`file://localhost${bare}`)).toBe(`file://localhost${bare}`);
});

test("runGit returns the exit code and output of a command that finishes in time", async () => {
	const { repo, cleanup } = await hangingStatusRepo();
	cleanups.push(cleanup);
	const head = await runGit(["-C", repo, "rev-parse", "--verify", "HEAD"], { timeoutMs: 10_000 });
	expect(head.exitCode).toBe(0);
	expect(head.stdout.trim()).toMatch(/^[0-9a-f]{40}$/);
	const missing = await runGit(["-C", repo, "rev-parse", "--verify", "--quiet", "refs/heads/absent"], {
		timeoutMs: 10_000,
	});
	expect(missing.exitCode).not.toBe(0);
	expect(missing.stdout).toBe("");
});
