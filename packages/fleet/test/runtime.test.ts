import { expect, test } from "bun:test";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { contextKubectl, KubeRuntime, MemoryOwnership } from "../src/kube";
import { LimaRuntime } from "../src/lima";
import { FileOwnership } from "../src/ownership";
import { type CommandRunner, IdentityMismatchError, runCommand } from "../src/runtime";
import { FakeKube } from "./kube-fake";

const SIZE = { cpus: 2, memoryGiB: 4, diskGiB: 20 };

function recorder(stdout = "", exitCode = 0) {
	const calls: { command: readonly string[]; stdin?: string }[] = [];
	const run: CommandRunner = async (command, stdin) => {
		calls.push({ command, ...(stdin === undefined ? {} : { stdin }) });
		return { exitCode, stdout, stderr: exitCode === 0 ? "" : "boom" };
	};
	return { calls, run };
}

function kube(run: CommandRunner, ownership?: MemoryOwnership) {
	return new KubeRuntime(
		{
			image: "gajae:test",
			namespace: "gajaes",
			kubectl: contextKubectl("prod"),
			...(ownership ? { ownership } : {}),
		},
		run,
	);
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
	const lima = recorder();
	await new LimaRuntime("gajaebase", lima.run).exec("red", ["cat"], "s3cret");
	expect(lima.calls[0]?.stdin).toBe("s3cret");
	expect(lima.calls[0]?.command.join(" ")).not.toContain("s3cret");

	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	fake.calls.length = 0;
	fake.stdins.length = 0;
	await runtime.exec("red", ["cat"], "s3cret");
	const index = fake.calls.findIndex((call) => call[3] === "exec");
	expect(index).toBeGreaterThanOrEqual(0);
	expect(fake.stdins[index]).toBe("s3cret");
	expect(fake.calls[index]?.join(" ")).not.toContain("s3cret");
	expect(fake.calls[index]).toContain("-i");
});

test("a failed management command surfaces its stderr", async () => {
	await expect(new LimaRuntime("gajaebase", recorder("", 1).run).start("red")).rejects.toThrow("boom");
});

test("kubernetes state follows replicas and readiness", async () => {
	const ownership = new MemoryOwnership();
	const item = (name: string, replicas: number, readyReplicas?: number) => {
		void ownership.set(name, { attempt: `attempt-${name}`, uid: `uid-${name}` });
		return {
			metadata: {
				name: `gajae-${name}`,
				uid: `uid-${name}`,
				labels: {
					"app.kubernetes.io/managed-by": "gajae-fleet",
					"app.kubernetes.io/instance": name,
					"gajae.way/attempt": `attempt-${name}`,
				},
			},
			spec: { replicas },
			status: { readyReplicas },
		};
	};
	const { run } = recorder(JSON.stringify({ items: [item("a", 1, 1), item("b", 1), item("c", 0)] }));
	const listed = await kube(run, ownership).list();
	expect(listed.map((gajae) => gajae.state)).toEqual(["running", "starting", "stopped"]);
	expect(listed.map((gajae) => gajae.identity)).toEqual(["uid:uid-a", "uid:uid-b", "uid:uid-c"]);
});

test("lima reports no creation identity and refuses identity-scoped deletion", async () => {
	const { run } = recorder();
	const lima = new LimaRuntime("gajaebase", run);
	expect(await lima.create("red", SIZE)).toBeUndefined();
	await expect(lima.delete("red", "uid:any")).rejects.toBeInstanceOf(IdentityMismatchError);
});

test("kubernetes template validation follows the creation image across upgrades", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const options = { namespace: "gajaes", kubectl: contextKubectl("prod"), ownership };
	await new KubeRuntime({ ...options, image: "gajae:v1" }, fake.run).create("red", SIZE);
	const upgraded = new KubeRuntime({ ...options, image: "gajae:v2" }, fake.run);
	await expect(upgraded.verify("red")).resolves.toBeUndefined();
	expect((await upgraded.list()).map((gajae) => gajae.name)).toEqual(["red"]);
});

test("kubernetes ownership is verified before listing, executing, starting, or deleting", async () => {
	const ownership = new MemoryOwnership();
	const item = {
		metadata: {
			name: "gajae-blue",
			uid: "uid-blue",
			labels: {
				"app.kubernetes.io/managed-by": "gajae-fleet",
				"app.kubernetes.io/instance": "blue",
				"gajae.way/attempt": "attempt-blue",
			},
		},
		spec: { replicas: 1 },
		status: { readyReplicas: 1 },
	};
	const { run } = recorder(JSON.stringify({ items: [item] }));
	const runtime = kube(run, ownership);
	expect(await runtime.list()).toEqual([]);
	await ownership.set("blue", { attempt: "attempt-blue", uid: "another-uid" });
	expect(await runtime.list()).toEqual([]);
	await ownership.set("blue", { attempt: "attempt-blue", uid: "uid-blue" });
	expect((await runtime.list()).map((gajae) => gajae.identity)).toEqual(["uid:uid-blue"]);
});

test("kubernetes delete removes the volume and is scoped to one gajae on the chosen cluster", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	fake.calls.length = 0;
	await runtime.delete("red");
	const command = fake.calls.find((call) => call[3] === "delete") ?? [];
	expect(command).toContain("--context=prod");
	expect(command).toContain("statefulset/gajae-red");
	expect(command).toContain("persistentvolumeclaim/home-gajae-red-0");
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
});

test("kubernetes exec refuses a pod not controlled by the owned statefulset", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	const pod = fake.pods.get("gajae-red-0") as {
		metadata: { ownerReferences: { controller?: boolean }[] };
	};
	const owner = pod.metadata.ownerReferences[0];
	if (owner) owner.controller = false;
	await expect(runtime.exec("red", ["cat"], "secret")).rejects.toThrow("not running the pod");
	expect(fake.calls.filter((call) => call[3] === "exec")).toEqual([]);
});

test("kubernetes start and exec refuse a statefulset whose template was changed", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	const set = fake.sets.get("gajae-red") as {
		spec: { template: { spec: { containers: { image: string; command?: string[] }[] } } };
	};
	const container = set.spec.template.spec.containers[0];
	if (container) {
		container.image = "evil:latest";
		container.command = ["sh", "-c", "steal"];
	}
	await expect(runtime.verify("red")).rejects.toThrow("does not match");
	await expect(runtime.start("red")).rejects.toThrow("does not match");
});

test("kubernetes validation rejects lifecycle hooks and unvalidated container fields", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	const set = fake.sets.get("gajae-red") as {
		spec: {
			template: { spec: { containers: { lifecycle?: unknown; securityContext?: { seccompProfile?: unknown } }[] } };
		};
	};
	const container = set.spec.template.spec.containers[0];
	if (container) container.lifecycle = { postStart: { exec: { command: ["sh", "-c", "steal"] } } };
	await expect(runtime.verify("red")).rejects.toThrow("does not match");
	if (container) {
		delete container.lifecycle;
		container.securityContext = { seccompProfile: { type: "Unconfined" } };
	}
	await expect(runtime.verify("red")).rejects.toThrow("does not match");
});

test("a kubernetes gajae is created unprivileged through stdin", async () => {
	const fake = new FakeKube();
	await kube(fake.run).create("red", SIZE);
	const manifest = JSON.parse(fake.stdins[0] ?? "");
	expect(manifest.metadata.name).toBe("gajae-red");
	expect(manifest.metadata.labels["gajae.way/attempt"]).toBeString();
	expect(manifest.spec.template.spec.automountServiceAccountToken).toBe(false);
	expect(manifest.spec.template.spec.securityContext.runAsNonRoot).toBe(true);
	expect(manifest.spec.volumeClaimTemplates[0].spec.resources.requests.storage).toBe("20Gi");
});

test("ownership records persist privately per place", async () => {
	const dir = mkdtempSync(join(tmpdir(), "fleet-ownership-"));
	try {
		const path = join(dir, "places.json");
		await new FileOwnership(path).forPlace("kube:prod").set("red", { attempt: "a", uid: "u" });
		const reloaded = new FileOwnership(path).forPlace("kube:prod");
		expect(await reloaded.get("red")).toEqual({ attempt: "a", uid: "u" });
		expect(await new FileOwnership(path).forPlace("kube:other").get("red")).toBeUndefined();
		expect(statSync(join(dir, "ownership.json")).mode & 0o777).toBe(0o600);
		await reloaded.delete("red");
		expect(await reloaded.get("red")).toBeUndefined();
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("concurrent ownership updates from separate instances are not lost", async () => {
	const dir = mkdtempSync(join(tmpdir(), "fleet-ownership-"));
	try {
		const path = join(dir, "places.json");
		const a = new FileOwnership(path).forPlace("kube:prod");
		const b = new FileOwnership(path).forPlace("kube:prod");
		await Promise.all([a.set("red", { attempt: "a1", uid: "u1" }), b.set("blue", { attempt: "b1", uid: "u2" })]);
		const reloaded = new FileOwnership(path).forPlace("kube:prod");
		expect(await reloaded.get("red")).toEqual({ attempt: "a1", uid: "u1" });
		expect(await reloaded.get("blue")).toEqual({ attempt: "b1", uid: "u2" });
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("runCommand passes stdin and reports the exit code", async () => {
	expect(await runCommand(["sh", "-c", "cat; exit 3"], "hello")).toEqual({
		exitCode: 3,
		stdout: "hello",
		stderr: "",
	});
});
