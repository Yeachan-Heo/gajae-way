import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";

function read(path: string) {
	return readFileSync(new URL(`../${path}`, import.meta.url), "utf8");
}

function workflow(name: string) {
	return Bun.YAML.parse(read(`.github/workflows/${name}.yml`)) as {
		on: Record<string, { branches: string[] }>;
		jobs: { test: { steps: { with?: { "bun-version": string } }[] } };
	};
}

const main = workflow("ci");
const dev = workflow("dev-ci");

test("each branch has a single push and PR matrix", () => {
	expect(existsSync(new URL("../.github/workflows/build.yml", import.meta.url))).toBe(false);
	for (const event of ["push", "pull_request"]) {
		expect(main.on[event]?.branches).toEqual(["main"]);
		expect(dev.on[event]?.branches).toEqual(["dev"]);
	}
});

test("dev and main use identical runners and gates", () => {
	expect(dev.jobs).toEqual(main.jobs);
});

test("local CI reads the repository Bun pin from an active workflow", () => {
	const script = read("scripts/ci-local.sh");
	const name = script.match(/expected_bun=.*\.github\/workflows\/([\w-]+)\.yml/)?.[1];
	if (!name) throw new Error("Missing local workflow pin source");
	const steps = workflow(name).jobs.test.steps;
	const pin = steps.find((step) => step.with?.["bun-version"])?.with?.["bun-version"];
	expect(`bun@${pin}`).toBe(JSON.parse(read("package.json")).packageManager);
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
