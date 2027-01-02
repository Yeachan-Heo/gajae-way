import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";

function read(path: string) {
	return readFileSync(new URL(`../${path}`, import.meta.url), "utf8");
}

type Job = {
	needs?: string[];
	env?: Record<string, string>;
	"runs-on"?: string;
	if?: string;
	steps: { with?: { "bun-version": string } }[];
};

function workflow(name: string) {
	return Bun.YAML.parse(read(`.github/workflows/${name}.yml`)) as {
		on: Record<string, { branches?: string[]; "branches-ignore"?: string[] }>;
		jobs: Record<string, Job>;
	};
}

const main = workflow("ci");
const dev = workflow("dev-ci");

function withoutStackWiring(job: Job) {
	const { needs: _needs, env: _env, ...gate } = job;
	return gate;
}

test("each branch has a single push and PR matrix", () => {
	expect(existsSync(new URL("../.github/workflows/build.yml", import.meta.url))).toBe(false);
	expect(main.on.push?.branches).toEqual(["main"]);
	expect(main.on.pull_request?.branches).toEqual(["main"]);
	expect(dev.on.push?.branches).toEqual(["dev"]);
	// Stacked PRs target another feature branch; only main is excluded (ci.yml).
	expect(dev.on.pull_request?.["branches-ignore"]).toEqual(["main"]);
});

test("dev and main use identical runners and gates", () => {
	expect(dev.jobs.test).toBeDefined();
	expect(dev.jobs["docker-image"]).toBeDefined();
	expect(withoutStackWiring(dev.jobs.test)).toEqual(main.jobs.test);
	expect(withoutStackWiring(dev.jobs["docker-image"])).toEqual(main.jobs["docker-image"]);
});

test("dev CI resolves stacked PRs against dev and exposes a stable integration gate", () => {
	expect(dev.jobs.test.needs).toEqual(["resolve-effective-base"]);
	expect(dev.jobs["docker-image"].needs).toEqual(["resolve-effective-base"]);
	expect(dev.jobs["resolve-effective-base"]).toBeDefined();
	const gate = dev.jobs["integration-gate"];
	expect(gate).toBeDefined();
	expect(gate.needs).toEqual(["resolve-effective-base", "test", "docker-image"]);
	// Title/body-only edits must not skip the required gate: a skipped required
	// job is reported as success even when dependency validation failed.
	expect(gate.if).toContain("always()");
	expect(gate.if).not.toContain("edited");
	expect(gate.if).not.toContain("changes");
});

test("local CI reads the repository Bun pin from an active workflow", () => {
	const script = read("scripts/ci-local.sh");
	const name = script.match(/expected_bun=.*\.github\/workflows\/([\w-]+)\.yml/)?.[1];
	if (!name) throw new Error("Missing local workflow pin source");
	const steps = workflow(name).jobs.test?.steps ?? [];
	const pin = steps.find((step) => step.with?.["bun-version"])?.with?.["bun-version"];
	expect(`bun@${pin}`).toBe(JSON.parse(read("package.json")).packageManager);
});

test("release publishes the versioned image before the GitHub release and keeps the graph acyclic", () => {
	const jobs = workflow("release").jobs;
	const needs = (name: string) => {
		const raw = jobs[name]?.needs as string | string[] | undefined;
		return raw === undefined ? [] : Array.isArray(raw) ? raw : [raw];
	};
	expect(jobs["build-image"]?.if).toContain("github.ref_type == 'tag'");
	expect(jobs["publish-image"]?.if).toContain("github.ref_type == 'tag'");
	expect(needs("build-image")).toContain("build-binaries");
	expect(needs("build-image")).not.toContain("github-release");
	expect(needs("publish-image")).toContain("build-image");
	expect(needs("github-release")).toEqual(
		expect.arrayContaining(["publish-npm", "build-binaries", "build-app", "publish-image"]),
	);
	expect(jobs["github-release"]?.if).toContain("github.ref_type == 'tag'");
	const visiting = new Set<string>();
	const visited = new Set<string>();
	const visit = (name: string) => {
		if (visited.has(name)) return;
		if (visiting.has(name)) throw new Error(`workflow job cycle at ${name}`);
		if (!jobs[name]) throw new Error(`missing workflow job ${name}`);
		visiting.add(name);
		for (const need of needs(name)) visit(need);
		visiting.delete(name);
		visited.add(name);
	};
	for (const name of Object.keys(jobs)) visit(name);
});

test("only a release tag on main reaches the signing secrets", () => {
	const job = workflow("release").jobs["build-app"] as unknown as {
		environment: string;
		steps: { if?: string; run?: string; env?: Record<string, string> }[];
	};
	expect(job.environment).toContain("github.ref_type == 'tag' && 'release' || 'build'");
	const secret = job.steps.filter((step) => JSON.stringify(step).includes("secrets."));
	expect(secret).toHaveLength(1);
	expect(secret[0]?.if).toBe("github.ref_type == 'tag'");
	expect(secret[0]?.run).toContain('git merge-base --is-ancestor "$GITHUB_SHA" origin/main');
});

test("READMEs link the active CI workflows and document their branch coverage", () => {
	for (const file of ["README.md", "README.ko.md"]) {
		const readme = read(file);
		expect(readme).not.toContain("build.yml");
		expect(readme).toContain('<a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml">');
		expect(readme).toContain('src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"');
		expect(readme).toContain("[`ci.yml`](.github/workflows/ci.yml)");
		expect(readme).toContain("[`dev-ci.yml`](.github/workflows/dev-ci.yml)");
		for (const branch of ["main", "dev", "v*"]) expect(readme).toContain(`\`${branch}\``);
	}
});
