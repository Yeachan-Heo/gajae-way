import { afterEach, describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { installLaneGuard } from "../src/guard/gh-guard";

const fixtures: string[] = [];
afterEach(() => {
	for (const path of fixtures.splice(0)) rmSync(path, { recursive: true, force: true });
});

function installWithPath(home: string, lane: string, path: string) {
	const previous = process.env.PATH;
	try {
		process.env.PATH = path;
		return installLaneGuard(home, lane);
	} finally {
		if (previous === undefined) delete process.env.PATH;
		else process.env.PATH = previous;
	}
}

function fixture(lane = "feature/a") {
	const home = mkdtempSync(join(tmpdir(), "lane guard '"));
	fixtures.push(home);
	const downstream = join(home, "downstream");
	mkdirSync(downstream);
	for (const command of ["gh", "git"]) {
		writeFileSync(
			join(downstream, command),
			`#!/bin/sh
if [ "$1" = child ]; then exec git push origin main; fi
printf '%s\\n' 'downstream:${command}' "$PATH" "$GH_CONFIG_DIR" "tokens:$GH_TOKEN:$GITHUB_TOKEN:$GH_ENTERPRISE_TOKEN:$GITHUB_ENTERPRISE_TOKEN"
printf '<%s>\\n' "$@"
exit 23
`,
			{ mode: 0o700 },
		);
	}
	const guard = installWithPath(home, lane, downstream);
	const run = (command: "gh" | "git", args: string[], input = "") =>
		spawnSync("/bin/sh", ["-c", 'exec "$@"', "lane", command, ...args], {
			env: {
				...guard.env,
				GH_TOKEN: "secret",
				GITHUB_TOKEN: "secret",
				GH_ENTERPRISE_TOKEN: "secret",
				GITHUB_ENTERPRISE_TOKEN: "secret",
			},
			encoding: "utf8",
			input,
		});
	return { home, downstream, guard, run };
}

function expectBlocked(result: ReturnType<ReturnType<typeof fixture>["run"]>) {
	expect(result.error).toBeUndefined();
	expect(result.status).toBe(1);
	expect(result.stdout).toBe("");
	expect(result.stderr).toContain("lane policy");
}

function expectAllowed(result: ReturnType<ReturnType<typeof fixture>["run"]>) {
	expect(result.error).toBeUndefined();
	expect(result.status).toBe(23);
	expect(result.stdout).toContain("downstream:");
	expect(result.stderr).toBe("");
}

describe("installed lane guard", () => {
	test("uses private, hashed, deterministic paths and no JS runtime", () => {
		const { home, downstream, guard, run } = fixture("../../outside");
		const expected = join(home, "lane-gh", createHash("sha256").update("../../outside").digest("hex"));
		expect(guard.env.GH_CONFIG_DIR).toBe(expected);
		expect(guard.unsetEnv).toEqual(["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"]);
		for (const directory of [join(home, "lane-gh"), expected, join(expected, "bin")]) {
			expect(statSync(directory).mode & 0o777).toBe(0o700);
		}
		for (const command of ["gh", "git"]) {
			const path = join(expected, "bin", command);
			expect(statSync(path).mode & 0o777).toBe(0o700);
			expect(readFileSync(path, "utf8").startsWith("#!/bin/sh\n")).toBe(true);
		}
		const result = run("gh", ["pr", "create", "--title", "quoted ' title $HOME"]);
		expectAllowed(result);
		expect(result.stdout).toContain(`\n${downstream}\n${expected}\ntokens::::\n`);
		expect(result.stdout).toContain("<quoted ' title $HOME>");
		expect(installWithPath(home, "../../outside", guard.env.PATH)).toEqual(guard);
		expectAllowed(run("gh", ["pr", "edit", "1"]));
		const other = installWithPath(home, "other", guard.env.PATH);
		expect(other.env.GH_CONFIG_DIR).not.toBe(expected);
		expect(other.env.PATH).toBe(`${join(other.env.GH_CONFIG_DIR!, "bin")}:${downstream}`);
	});

	test("downstream child commands receive original PATH instead of recursing", () => {
		const { run } = fixture();
		const result = run("gh", ["child"]);
		expectAllowed(result);
		expect(result.stdout).toContain("downstream:git");
		expect(result.stdout).toContain("<main>");
	});

	test("propagates missing downstream executable failure", () => {
		const { home, guard } = fixture();
		const empty = join(home, "empty");
		mkdirSync(empty);
		const installed = installWithPath(home, "missing", empty);
		const result = spawnSync(join(installed.env.GH_CONFIG_DIR!, "bin", "gh"), ["pr", "create"], {
			env: guard.env,
			encoding: "utf8",
		});
		expect(result.status).toBe(127);
	});

	test("repairs overly permissive existing directories", () => {
		const { home, downstream, guard } = fixture();
		chmodSync(guard.env.GH_CONFIG_DIR!, 0o777);
		installWithPath(home, "feature/a", downstream);
		expect(statSync(guard.env.GH_CONFIG_DIR!).mode & 0o777).toBe(0o700);
	});
});

describe("gh executable policy", () => {
	test("rejects PR merge, REST merge, GraphQL mutations and opaque API bodies", () => {
		const { run } = fixture();
		const blocked = [
			["pr", "merge", "123"],
			["--repo", "owner/repo", "pr", "merge", "123", "--auto"],
			["pr", "--repo=owner/repo", "merge"],
			["api", "repos/owner/repo/pulls/123/merge", "-X", "PUT"],
			["api", "-X", "PUT", "repos/owner/repo/pulls/123/merge?x=1"],
			["api", "repos/owner/repo/pulls/123/merge#fragment", "-X", "PUT"],
			["api", "repos/owner/repo/merges", "-X", "POST"],
			["api", "graphql", "-f", "query=mutation { mergePullRequest(input: {}) { clientMutationId } }"],
			[
				"api",
				"graphql",
				"-f",
				'query=mutation { enqueuePullRequest(input: { pullRequestId: "PR_1" }) { clientMutationId } }',
			],
			["api", "graphql", "--raw-field", "query=mutation { enqueuePullRequest(input: {}) { clientMutationId } }"],
			["api", "repos/owner/repo/pulls/123/merge-async", "-X", "PUT"],
			["api", "repos/owner/repo/pulls/123/enqueue", "-X", "PUT"],
			["api", "repos/owner/repo/pulls/123/merge-queue", "-X", "PUT"],
			["api", "repos/owner/repo/pulls/123/auto_merge", "-X", "PUT"],
			["api", "graphql", "-f", "query=mutation { mergeBranch(input: {}) { clientMutationId } }"],
			["api", "graphql", "-Fquery=mutation { enablePullRequestAutoMerge(input: {}) { clientMutationId } }"],
			["api", "--raw-field=query=mutation { mergePullRequest(input: {}) { clientMutationId } }", "graphql"],
			["api", "graphql", "--field", "query=@query.graphql"],
			["api", "graphql", "-fquery=@query.graphql"],
			["api", "graphql", "-F", "query=@-"],
			["api", "graphql", "--input", "payload.json"],
			["api", "graphql", "--input=-"],
			["api", "repos/owner/repo/pulls/123/%6derge", "-X", "PUT"],
		];
		for (const args of blocked) expectBlocked(run("gh", args, '{"query":"mutation { mergePullRequest }"}'));
	});

	test("allows PR authoring and transparent safe API requests", () => {
		const { run } = fixture();
		for (const operation of ["create", "edit", "comment", "review"]) {
			expectAllowed(run("gh", ["-Rowner/repo", "pr", operation, "--body", "review text"]));
		}
		for (const args of [
			[],
			["api", "repos/owner/repo/pulls", "-X", "POST", "-f", "title=My PR"],
			["api", "graphql", "-f", "query=query { viewer { login } }"],
			["api", "repos/owner/repo", "-i"],
		])
			expectAllowed(run("gh", args));
	});
});

describe("git executable policy", () => {
	test("rejects protected destinations and ambiguous pushes", () => {
		const { run } = fixture();
		for (const args of [
			["push"],
			["push", "origin"],
			["push", "--all", "origin"],
			["push", "--mirror", "origin"],
			["push", "--tags", "origin"],
			["push", "origin", "main"],
			["push", "origin", "dev"],
			["push", "origin", "refs/heads/main"],
			["push", "origin", "feature:dev"],
			["push", "origin", "+HEAD:refs/heads/main"],
			["push", "origin", ":refs/heads/dev"],
			["push", "origin", ":"],
			["push", "origin", "HEAD"],
			["push", "origin", "feature:"],
			["push", "origin", "refs/heads/*:refs/heads/*"],
			["push", "origin", "feature", "main"],
			["-C", "/tmp", "push", "origin", "main"],
			["-c", "remote.origin.push=main", "push", "origin", "feature"],
			["push", "--receive-pack=unsafe", "origin", "feature"],
			["push", "--repo=origin", "feature"],
			["push", "origin", "HEAD:refs/tags/main"],
		])
			expectBlocked(run("git", args));
	});

	test("allows explicit feature destinations and non-push work", () => {
		const { run } = fixture();
		for (const args of [
			["status"],
			["fetch", "origin"],
			["commit", "-m", "work"],
			["push", "origin", "feature/topic"],
			["push", "-u", "origin", "refs/heads/feature/topic"],
			["push", "--force-with-lease", "origin", "HEAD:refs/heads/feature/topic"],
			["push", "origin", "+main:feature/topic", "dev:feature/other"],
			["-C", "/tmp", "push", "--", "origin", "feature/topic"],
		])
			expectAllowed(run("git", args));
	});
});
