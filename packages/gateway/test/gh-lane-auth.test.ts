import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { probeLaneGitHubAuth } from "../src/guard/gh-guard";

const homes: string[] = [];
afterEach(() => {
	for (const home of homes.splice(0)) rmSync(home, { recursive: true, force: true });
});

function fixture(script: string) {
	const home = mkdtempSync(join(tmpdir(), "gh-auth-probe-"));
	homes.push(home);
	const hash = createHash("sha256").update("owned-lane").digest("hex");
	const bin = join(home, "lane-gh", hash, "bin");
	mkdirSync(bin, { recursive: true });
	writeFileSync(join(bin, "gh"), `#!/bin/sh\n${script}\n`, { mode: 0o700 });
	return home;
}

test.each([
	["echo octocat", "authenticated"],
	["echo 'not logged into any GitHub hosts' >&2; exit 1", "unauthenticated"],
	["echo 'HTTP 401: Bad credentials' >&2; exit 1", "unauthenticated"],
	["echo 'network timeout' >&2; exit 1", "unavailable"],
	["echo octocat; echo 'failure' >&2; exit 1", "unavailable"],
	["echo 'not a login'", "unavailable"],
] as const)("isolated GitHub probe: %s", async (script, expected) => {
	const home = fixture(script);
	expect(await probeLaneGitHubAuth(home, "owned-lane")).toBe(expected);
	expect(await probeLaneGitHubAuth(home, "other-lane")).toBe("unavailable");
});

test("a hung GitHub CLI returns unavailable within the deadline", async () => {
	const home = fixture("exec /bin/sleep 30");
	const started = Date.now();
	expect(await probeLaneGitHubAuth(home, "owned-lane")).toBe("unavailable");
	expect(Date.now() - started).toBeLessThan(20_000);
}, 25_000);
