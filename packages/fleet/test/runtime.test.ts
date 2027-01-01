import { expect, test } from "bun:test";
import { contextKubectl, KubeRuntime } from "../src/kube";
import { LimaRuntime } from "../src/lima";
import { type CommandRunner, runCommand } from "../src/runtime";

const SIZE = { cpus: 2, memoryGiB: 4, diskGiB: 20 };

function recorder(stdout = "", exitCode = 0) {
	const calls: { command: readonly string[]; stdin?: string }[] = [];
	const run: CommandRunner = async (command, stdin) => {
		calls.push({ command, ...(stdin === undefined ? {} : { stdin }) });
		return { exitCode, stdout, stderr: exitCode === 0 ? "" : "boom" };
	};
	return { calls, run };
}

function kube(run: CommandRunner) {
	return new KubeRuntime({ image: "gajae:test", namespace: "gajaes", kubectl: contextKubectl("prod") }, run);
}

test("lima lists only the VMs this app owns", async () => {
	const lines = [
		{ name: "gajae-red", status: "Running" },
		{ name: "gajae-blue", status: "Stopped" },
		{ name: "gajae-odd", status: "Broken" },
		{ name: "docker", status: "Running" },
		{ name: "gajaebase", status: "Stopped" },
	];
	const { run } = recorder(`${lines.map((line) => JSON.stringify(line)).join("\n")}\n`);
	expect(await new LimaRuntime("gajaebase", run).list()).toEqual([
		{ name: "red", state: "running" },
		{ name: "blue", state: "stopped" },
		{ name: "odd", state: "broken" },
	]);
	expect(await new LimaRuntime("gajaebase", recorder("").run).list()).toEqual([]);
});

test("a name that could become a flag or another object is refused before any command runs", async () => {
	const { calls, run } = recorder();
	for (const name of ["", "-f", "Red", "a/b", "a,b", "red-", "a".repeat(31)]) {
		await expect(new LimaRuntime("gajaebase", run).delete(name)).rejects.toThrow("name must be");
		await expect(kube(run).delete(name)).rejects.toThrow("name must be");
	}
	expect(calls).toEqual([]);
});

test("two local gajaes created at once share one base build", async () => {
	const instances = new Set<string>();
	const calls: (readonly string[])[] = [];
	let builds = 0;
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const building = new Promise<void>((resolve) => {
		started = resolve;
	});
	const run: CommandRunner = async (command) => {
		calls.push(command);
		const verb = command[1];
		if (verb === "list") return { exitCode: 0, stdout: [...instances].join("\n"), stderr: "" };
		const named = command.find((argument) => argument.startsWith("--name="))?.slice("--name=".length);
		if (verb === "start") {
			const name = named ?? command.at(-1) ?? "";
			instances.add(name);
			if (named !== undefined) {
				builds += 1;
				started();
				await gate;
			}
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		if (verb === "rename") {
			instances.delete(command.at(-2) ?? "");
			instances.add(command.at(-1) ?? "");
		}
		if (verb === "clone") instances.add(command.at(-1) ?? "");
		if (verb === "delete") instances.delete(command.at(-1) ?? "");
		return { exitCode: 0, stdout: "", stderr: "" };
	};
	const lima = new LimaRuntime("gajaebase", run);
	const first = lima.create("red", SIZE);
	await building;
	const second = lima.create("blue", SIZE);
	await Bun.sleep(10);
	release();
	await Promise.all([first, second]);
	expect(builds).toBe(1);
	expect([...instances].filter((name) => name.startsWith("gajae-")).sort()).toEqual(["gajae-blue", "gajae-red"]);
	expect(calls.some((call) => call[1] === "delete" && call.includes("gajaebase-building"))).toBe(false);
});

test("secrets reach a gajae through stdin only", async () => {
	const { calls, run } = recorder();
	await new LimaRuntime("gajaebase", run).exec("red", ["cat"], "s3cret");
	await kube(run).exec("red", ["cat"], "s3cret");
	for (const call of calls) {
		expect(call.stdin).toBe("s3cret");
		expect(call.command.join(" ")).not.toContain("s3cret");
	}
	expect(calls[1]?.command).toContain("-i");
});

test("a failed management command surfaces its stderr", async () => {
	await expect(new LimaRuntime("gajaebase", recorder("", 1).run).start("red")).rejects.toThrow("boom");
});

test("kubernetes state follows replicas and readiness", async () => {
	const item = (name: string, replicas: number, readyReplicas?: number) => ({
		metadata: { labels: { "app.kubernetes.io/instance": name } },
		spec: { replicas },
		status: { readyReplicas },
	});
	const { run } = recorder(JSON.stringify({ items: [item("a", 1, 1), item("b", 1), item("c", 0)] }));
	expect((await kube(run).list()).map((gajae) => gajae.state)).toEqual(["running", "starting", "stopped"]);
});

test("kubernetes delete removes the volume and is scoped to one gajae on the chosen cluster", async () => {
	const { calls, run } = recorder();
	await kube(run).delete("red");
	const command = calls[0]?.command ?? [];
	expect(command).toContain("--context=prod");
	expect(command).toContain("statefulset,persistentvolumeclaim");
	expect(command).toContain("app.kubernetes.io/managed-by=gajae-fleet,app.kubernetes.io/instance=red");
});

test("a kubernetes gajae is created unprivileged through stdin", async () => {
	const { calls, run } = recorder();
	await kube(run).create("red", SIZE);
	const manifest = JSON.parse(calls[0]?.stdin ?? "");
	expect(manifest.metadata.name).toBe("gajae-red");
	expect(manifest.spec.template.spec.automountServiceAccountToken).toBe(false);
	expect(manifest.spec.template.spec.securityContext.runAsNonRoot).toBe(true);
	expect(manifest.spec.volumeClaimTemplates[0].spec.resources.requests.storage).toBe("20Gi");
});

test("runCommand passes stdin and reports the exit code", async () => {
	expect(await runCommand(["sh", "-c", "cat; exit 3"], "hello")).toEqual({
		exitCode: 3,
		stdout: "hello",
		stderr: "",
	});
});
