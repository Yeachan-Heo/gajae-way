import { expect, test } from "bun:test";

test("release Darwin arm64 runners match the build workflow", async () => {
	type Target = { os: string; platform: string; arch: string };
	type Workflow = { jobs: Record<string, { strategy: { matrix: { include: Target[] } } }> };
	const readWorkflow = async (name: string) => {
		const url = new URL(`../../../.github/workflows/${name}.yml`, import.meta.url);
		return Bun.YAML.parse(await Bun.file(url).text()) as Workflow;
	};
	const darwinRunners = (workflow: Workflow, job: string) =>
		workflow.jobs[job]?.strategy.matrix.include
			.filter(({ platform, arch }) => platform === "darwin" && arch === "arm64")
			.map(({ os }) => os);
	const expected = darwinRunners(await readWorkflow("build"), "test");
	expect(expected).toHaveLength(1);
	const release = await readWorkflow("release");
	for (const job of ["verify", "build-binaries"]) {
		expect(darwinRunners(release, job)).toEqual(expected);
	}
});
