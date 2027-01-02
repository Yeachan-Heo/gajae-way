import { expect, test } from "bun:test";
import {
	chmodSync,
	copyFileSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	renameSync,
	rmSync,
	statSync,
	writeFileSync,
} from "node:fs";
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
		{ name: "gajae-foreign", status: "Running" },
		{ name: "docker", status: "Running" },
		{ name: "gajaebase", status: "Stopped" },
	];
	const ownership = new MemoryOwnership();
	for (const name of ["red", "blue", "odd"]) await ownership.set(name, { attempt: `attempt-${name}` });
	const { run } = recorder(`${lines.map((line) => JSON.stringify(line)).join("\n")}\n`);
	expect(await new LimaRuntime("gajaebase", run, "limactl", ownership).list()).toEqual([
		{ name: "red", state: "running" },
		{ name: "blue", state: "stopped" },
		{ name: "odd", state: "broken" },
	]);
	expect(await new LimaRuntime("gajaebase", recorder("").run, "limactl", ownership).list()).toEqual([]);
});

/** A limactl whose VMs live in a temporary folder and load like Lima 2.2.0 without krunkit. */
function fakeLima(defaultDriver: string) {
	const home = mkdtempSync(join(tmpdir(), "lima-home-"));
	const calls: (readonly string[])[] = [];
	const dir = (name: string) => join(home, name);
	const config = (name: string) => join(home, name, "lima.yaml");
	const diskBytes = (format: "raw" | "qcow2" | "asif") => {
		const buffer = Buffer.alloc(512);
		if (format === "qcow2") Buffer.from("QFI\xfb", "latin1").copy(buffer);
		if (format === "asif") Buffer.from("shdw").copy(buffer);
		return buffer;
	};
	const add = (name: string, yaml: string, disk?: "raw" | "qcow2" | "asif") => {
		mkdirSync(join(home, name), { recursive: true });
		writeFileSync(config(name), yaml);
		if (disk !== undefined) writeFileSync(join(home, name, "disk"), diskBytes(disk));
	};
	const diskFormat = (name: string): "raw" | "qcow2" | "asif" | undefined => {
		try {
			const bytes = readFileSync(join(home, name, "disk"));
			if (bytes.subarray(0, 4).toString("latin1") === "QFI\xfb") return "qcow2";
			if (bytes.subarray(0, 4).equals(Buffer.from("shdw"))) return "asif";
			return "raw";
		} catch {
			return undefined;
		}
	};
	const driver = (name: string) => {
		const yaml = readFileSync(config(name), "utf8");
		try {
			const parsed = Bun.YAML.parse(yaml) as unknown;
			if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
				const value = (parsed as Record<string, unknown>).vmType;
				if (value !== undefined && value !== null) return String(value);
			}
		} catch {}
		return defaultDriver;
	};
	const run: CommandRunner = async (command) => {
		calls.push(command);
		const ok = (stdout = "") => ({ exitCode: 0, stdout, stderr: "" });
		const last = command.at(-1) ?? "";
		const source = command.at(-2) ?? "";
		const named = command.find((argument) => argument.startsWith("--name="))?.slice("--name=".length);
		const broken = (name: string) => driver(name) === "krunkit";
		switch (command[1]) {
			case "list": {
				if (command[3] === "{{.Name}}") return ok(readdirSync(home).join("\n"));
				const error = `\nfailed to resolve vm for ${config(last)}\nvmType \`krunkit\` is not a registered driver`;
				return ok(`${join(home, last)}${broken(last) ? error : ""}\n`);
			}
			case "start": {
				const type = command.find((argument) => argument.startsWith("--vm-type="))?.slice("--vm-type=".length);
				if (named) add(named, type ? `cpus: 2\nvmType: ${type}\n` : "cpus: 2\n");
				const target = named ?? last;
				// The flag does not help a VM whose config fails to load, and vz rejects qcow2 disks.
				if (broken(target)) return { exitCode: 1, stdout: "", stderr: "configuration errors" };
				if (driver(target) === "vz" && diskFormat(target) === "qcow2")
					return { exitCode: 1, stdout: "", stderr: "disk format" };
				return ok();
			}
			case "rename":
				renameSync(join(home, source), join(home, last));
				return ok();
			case "clone": {
				if (broken(source)) return { exitCode: 2, stdout: "", stderr: "panic" };
				add(last, readFileSync(config(source), "utf8"));
				try {
					copyFileSync(join(home, source, "disk"), join(home, last, "disk"));
				} catch {}
				return ok();
			}
			default:
				return ok();
		}
	};
	const ownership = new MemoryOwnership();
	const lima = (platform: NodeJS.Platform) =>
		new LimaRuntime("gajaebase", run, "limactl", ownership, undefined, platform);
	const read = (name: string) => readFileSync(config(name), "utf8");
	const ownBase = async (attempt = "base-owner") => {
		writeFileSync(join(home, "gajaebase", "gajae-base"), attempt);
		await ownership.set("__base", { attempt });
	};
	return {
		add,
		calls,
		dir,
		diskFormat,
		lima,
		ownBase,
		ownership,
		read,
		remove: () => rmSync(home, { recursive: true }),
	};
}

test("lima builds the macOS base with vz, and its clones keep it", async () => {
	const fake = fakeLima("krunkit");
	try {
		await fake.lima("darwin").create("red", SIZE);
		expect(fake.read("gajae-red")).toContain("vmType: vz");
	} finally {
		fake.remove();
	}
});

test("lima starts and clones macOS VMs that were made while krunkit was the default", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajaebase", "cpus: 2", "raw");
		await fake.ownBase();
		fake.add("gajae-blue", "cpus: 2", "raw");
		await fake.ownership.set("blue", { attempt: "existing" });
		const lima = fake.lima("darwin");
		await lima.start("blue");
		await lima.start("blue");
		expect(fake.read("gajae-blue")).toBe("cpus: 2\nvmType: vz\n");
		await lima.create("red", SIZE);
		expect(fake.read("gajae-red")).toBe("cpus: 2\nvmType: vz\n");
	} finally {
		fake.remove();
	}
});

test("lima keeps a qcow2 VM on qemu instead of switching it to vz", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajae-blue", "cpus: 2\n", "qcow2");
		await fake.ownership.set("blue", { attempt: "existing" });
		await fake.lima("darwin").start("blue");
		expect(fake.read("gajae-blue")).toBe("cpus: 2\nvmType: qemu\n");
		expect(fake.diskFormat("gajae-blue")).toBe("qcow2");
	} finally {
		fake.remove();
	}
});

test("lima does not rewrite a qcow2 base to vz before cloning", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajaebase", "cpus: 2\n", "qcow2");
		await fake.ownBase();
		await fake.lima("darwin").create("red", SIZE);
		expect(fake.read("gajaebase")).toBe("cpus: 2\nvmType: qemu\n");
		expect(fake.read("gajae-red")).toBe("cpus: 2\nvmType: qemu\n");
		expect(fake.diskFormat("gajae-red")).toBe("qcow2");
	} finally {
		fake.remove();
	}
});

test("lima leaves an unprovenanced base collision untouched", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajaebase", "cpus: 2\n", "raw");
		await fake.ownership.set("__base", { attempt: "stale-owner" });
		await expect(fake.lima("darwin").create("red", SIZE)).rejects.toThrow("panic");
		expect(fake.read("gajaebase")).toBe("cpus: 2\n");
	} finally {
		fake.remove();
	}
});

test("lima treats a null vmType as unset when repairing an unavailable default", async () => {
	const fake = fakeLima("krunkit");
	try {
		const configs = ["cpus: 2\nvmType: null\n", 'cpus: 2\n"vmType": null\n', "cpus: 2\nvmType:\n"];
		for (const [index, yaml] of configs.entries()) {
			const name = `null${index}`;
			fake.add(`gajae-${name}`, yaml, "raw");
			await fake.ownership.set(name, { attempt: "existing" });
			await fake.lima("darwin").start(name);
			expect(fake.read(`gajae-${name}`)).toBe("cpus: 2\nvmType: vz\n");
		}
	} finally {
		fake.remove();
	}
});

test("lima leaves the old config when an atomic repair write fails and recovers later", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajae-blue", "cpus: 2", "raw");
		await fake.ownership.set("blue", { attempt: "existing" });
		const instanceDir = fake.dir("gajae-blue");
		const lock = join(instanceDir, "lima.yaml.lock");
		writeFileSync(lock, "", { mode: 0o600 });
		chmodSync(instanceDir, 0o500);
		try {
			await expect(fake.lima("darwin").start("blue")).rejects.toThrow();
		} finally {
			chmodSync(instanceDir, 0o700);
		}
		expect(fake.read("gajae-blue")).toBe("cpus: 2");
		// A leftover staging file from an interrupted write does not block the next repair.
		writeFileSync(join(instanceDir, "lima.yaml.interrupted.tmp"), "vmType: ");
		await fake.lima("darwin").start("blue");
		expect(fake.read("gajae-blue")).toBe("cpus: 2\nvmType: vz\n");
	} finally {
		fake.remove();
	}
});

test("lima keeps the driver of macOS VMs that load, and one named in the VM's own config", async () => {
	const fake = fakeLima("qemu");
	try {
		fake.add("gajae-blue", "cpus: 2\n");
		fake.add("gajae-own", "vmType: krunkit\n");
		for (const name of ["blue", "own"]) await fake.ownership.set(name, { attempt: "existing" });
		await fake.lima("darwin").start("blue");
		expect(fake.read("gajae-blue")).toBe("cpus: 2\n");
		await expect(fake.lima("darwin").start("own")).rejects.toThrow("configuration errors");
		expect(fake.read("gajae-own")).toBe("vmType: krunkit\n");
		expect(fake.calls.flat().filter((argument) => argument.startsWith("--vm-type"))).toEqual([]);
	} finally {
		fake.remove();
	}
});

test("lima does not append a duplicate driver when the VM names one with quoted or spaced YAML", async () => {
	const fake = fakeLima("krunkit");
	try {
		const configs = ['"vmType": krunkit\n', "'vmType': krunkit\n", "vmType : krunkit\n"];
		for (const [index, yaml] of configs.entries()) {
			const name = `own${index}`;
			fake.add(`gajae-${name}`, yaml);
			await fake.ownership.set(name, { attempt: "existing" });
			await expect(fake.lima("darwin").start(name)).rejects.toThrow("configuration errors");
			expect(fake.read(`gajae-${name}`)).toBe(yaml);
		}
	} finally {
		fake.remove();
	}
});

test("lima serializes concurrent driver repairs on one VM config", async () => {
	const fake = fakeLima("krunkit");
	try {
		fake.add("gajae-blue", "cpus: 2");
		await fake.ownership.set("blue", { attempt: "existing" });
		const lima = fake.lima("darwin");
		await Promise.all([lima.start("blue"), lima.start("blue"), lima.start("blue")]);
		expect(fake.read("gajae-blue")).toBe("cpus: 2\nvmType: vz\n");
	} finally {
		fake.remove();
	}
});

test("lima leaves the driver to limactl outside macOS", async () => {
	const fake = fakeLima("qemu");
	try {
		await fake.lima("linux").create("red", SIZE);
		expect(fake.read("gajae-red")).toBe("cpus: 2\n");
		expect(
			fake.calls.filter((call) => call[1] === "list" && call[3] === "{{.Dir}}{{range .Errors}}\n{{.}}{{end}}"),
		).toEqual([]);
	} finally {
		fake.remove();
	}
});

test("lima refuses to operate on an unmarked prefix collision", async () => {
	const { calls, run } = recorder();
	const lima = new LimaRuntime("gajaebase", run, "limactl", new MemoryOwnership());
	await expect(lima.delete("red")).rejects.toThrow("not owned");
	await expect(lima.verify("red")).rejects.toThrow("not owned");
	await expect(lima.start("red")).rejects.toThrow("not owned");
	await expect(lima.stop("red")).rejects.toThrow("not owned");
	await expect(lima.exec("red", ["id"])).rejects.toThrow("not owned");
	expect(calls).toEqual([]);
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
	const home = mkdtempSync(join(tmpdir(), "lima-race-"));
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
		if (verb === "list") {
			if (command[3] === "{{.Dir}}") return { exitCode: 0, stdout: join(home, command.at(-1) ?? ""), stderr: "" };
			return { exitCode: 0, stdout: [...instances].join("\n"), stderr: "" };
		}
		const named = command.find((argument) => argument.startsWith("--name="))?.slice("--name=".length);
		if (verb === "start") {
			const name = named ?? command.at(-1) ?? "";
			instances.add(name);
			mkdirSync(join(home, name), { recursive: true });
			if (named !== undefined) {
				builds += 1;
				started();
				await gate;
			}
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		if (verb === "rename") {
			const source = command.at(-2) ?? "";
			const target = command.at(-1) ?? "";
			instances.delete(source);
			instances.add(target);
			renameSync(join(home, source), join(home, target));
		}
		if (verb === "clone") {
			const target = command.at(-1) ?? "";
			instances.add(target);
			mkdirSync(join(home, target), { recursive: true });
		}
		if (verb === "delete") {
			const target = command.at(-1) ?? "";
			instances.delete(target);
			rmSync(join(home, target), { recursive: true, force: true });
		}
		return { exitCode: 0, stdout: "", stderr: "" };
	};
	const lima = new LimaRuntime("gajaebase", run);
	try {
		const first = lima.create("red", SIZE);
		await building;
		const second = lima.create("blue", SIZE);
		await Bun.sleep(10);
		release();
		await Promise.all([first, second]);
		expect(builds).toBe(1);
		expect([...instances].filter((name) => name.startsWith("gajae-")).sort()).toEqual(["gajae-blue", "gajae-red"]);
		expect(calls.some((call) => call[1] === "delete" && call.includes("gajaebase-building"))).toBe(false);
	} finally {
		rmSync(home, { recursive: true, force: true });
	}
});

test("a failed base start removes only its own staging VM", async () => {
	const instances = new Set<string>(["gajaebase-building"]);
	const calls: (readonly string[])[] = [];
	const run: CommandRunner = async (command) => {
		calls.push(command);
		const verb = command[1];
		if (verb === "list") return { exitCode: 0, stdout: [...instances].join("\n"), stderr: "" };
		const named = command.find((argument) => argument.startsWith("--name="))?.slice("--name=".length);
		if (verb === "start" && named !== undefined) {
			// limactl creates the instance before booting it, so a failed start leaves one behind.
			instances.add(named);
			return { exitCode: 1, stdout: "", stderr: "boot failed" };
		}
		if (verb === "delete") instances.delete(command.at(-1) ?? "");
		return { exitCode: 0, stdout: "", stderr: "" };
	};
	const lima = new LimaRuntime("gajaebase", run);
	await expect(lima.create("red", SIZE)).rejects.toThrow("boot failed");
	const staging = calls
		.find((call) => call[1] === "start")
		?.find((arg) => arg.startsWith("--name="))
		?.slice(7);
	expect(staging).toStartWith("gajaebase-building-");
	expect(staging).not.toBe("gajaebase-building");
	expect([...instances]).toEqual(["gajaebase-building"]);
	expect(calls.filter((call) => call[1] === "delete")).toEqual([["limactl", "delete", "--force", staging ?? ""]]);
});

test("a partial lima clone stays listed and deletable", async () => {
	const instances = new Set<string>(["gajaebase"]);
	let partial = true;
	const run: CommandRunner = async (command) => {
		const verb = command[1];
		if (verb === "list") {
			const names = [...instances];
			const json = command.at(-1) === "json";
			const lines = json ? names.map((name) => JSON.stringify({ name, status: "Stopped" })) : names;
			return { exitCode: 0, stdout: lines.join("\n"), stderr: "" };
		}
		if (verb === "clone") {
			if (partial) instances.add(command.at(-1) ?? "");
			return { exitCode: 1, stdout: "", stderr: "disk full" };
		}
		if (verb === "delete") instances.delete(command.at(-1) ?? "");
		return { exitCode: 0, stdout: "", stderr: "" };
	};
	const ownership = new MemoryOwnership();
	const lima = new LimaRuntime("gajaebase", run, "limactl", ownership);
	await expect(lima.create("red", SIZE)).rejects.toThrow("disk full");
	expect(await lima.list()).toEqual([{ name: "red", state: "stopped" }]);
	await lima.delete("red");
	expect([...instances]).toEqual(["gajaebase"]);

	partial = false;
	await expect(lima.create("red", SIZE)).rejects.toThrow("disk full");
	expect(await ownership.get("red")).toBeUndefined();
});

test("base preparation builds under a unique staging name", async () => {
	const home = mkdtempSync(join(tmpdir(), "lima-prepare-"));
	const instances = new Set<string>(["gajaebase-building"]);
	const calls: (readonly string[])[] = [];
	const run: CommandRunner = async (command) => {
		calls.push(command);
		const verb = command[1];
		if (verb === "list") {
			if (command[3] === "{{.Dir}}") return { exitCode: 0, stdout: join(home, command.at(-1) ?? ""), stderr: "" };
			return { exitCode: 0, stdout: [...instances].join("\n"), stderr: "" };
		}
		const named = command.find((argument) => argument.startsWith("--name="))?.slice("--name=".length);
		if (verb === "start" && named !== undefined) {
			instances.add(named);
			mkdirSync(join(home, named), { recursive: true });
		}
		if (verb === "rename") {
			const source = command.at(-2) ?? "";
			const target = command.at(-1) ?? "";
			instances.delete(source);
			instances.add(target);
			renameSync(join(home, source), join(home, target));
		}
		return { exitCode: 0, stdout: "", stderr: "" };
	};
	const lima = new LimaRuntime("gajaebase", run);
	try {
		await lima.prepare();
		const staging = calls
			.find((call) => call[1] === "start")
			?.find((arg) => arg.startsWith("--name="))
			?.slice(7);
		expect(staging).toStartWith("gajaebase-building-");
		expect(staging).not.toBe("gajaebase-building");
		expect(instances.has("gajaebase-building")).toBe(true);
		expect(instances.has("gajaebase")).toBe(true);
		expect(calls.some((call) => call[1] === "delete")).toBe(false);
	} finally {
		rmSync(home, { recursive: true, force: true });
	}
});

test("secrets reach a gajae through stdin only", async () => {
	const lima = recorder();
	const ownership = new MemoryOwnership();
	await ownership.set("red", { attempt: "a" });
	await new LimaRuntime("gajaebase", lima.run, "limactl", ownership).exec("red", ["cat"], "s3cret");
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
	const ownership = new MemoryOwnership();
	await ownership.set("red", { attempt: "a" });
	await expect(new LimaRuntime("gajaebase", recorder("", 1).run, "limactl", ownership).start("red")).rejects.toThrow(
		"boom",
	);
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
	const fake = fakeLima("krunkit");
	try {
		const lima = fake.lima("darwin");
		expect(await lima.create("red", SIZE)).toBeUndefined();
		await expect(lima.delete("red", "uid:any")).rejects.toBeInstanceOf(IdentityMismatchError);
	} finally {
		fake.remove();
	}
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
	const setUid = (fake.sets.get("gajae-red")?.metadata as { uid?: string } | undefined)?.uid;
	const claimUid = ([...fake.claims.values()][0]?.metadata as { uid?: string } | undefined)?.uid;
	fake.calls.length = 0;
	fake.stdins.length = 0;
	await runtime.delete("red");
	const deletes: (readonly string[])[] = [];
	const preconditionUids: string[] = [];
	for (const [index, call] of fake.calls.entries()) {
		if (call[3] !== "delete") continue;
		deletes.push(call);
		const options = JSON.parse(fake.stdins[index] ?? "{}") as { preconditions?: { uid?: string } };
		if (options.preconditions?.uid) preconditionUids.push(options.preconditions.uid);
	}
	expect(deletes).toHaveLength(2);
	expect(deletes.every((call) => call[1] === "--context=prod")).toBe(true);
	const paths = deletes.map((call) => call[5] ?? "");
	expect(paths).toContain("/apis/apps/v1/namespaces/gajaes/statefulsets/gajae-red");
	expect(paths.some((path) => path.startsWith("/api/v1/namespaces/gajaes/persistentvolumeclaims/home-"))).toBe(true);
	expect(preconditionUids.sort()).toEqual([setUid, claimUid].filter((uid): uid is string => uid !== undefined).sort());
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

test("a provisional kubernetes record is reconciled from the live attempt marker", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	fake.store(runtime.manifest("red", SIZE, "interrupted"));
	await ownership.set("red", { attempt: "interrupted", image: "gajae:test" });
	expect(await runtime.list()).toEqual([{ name: "red", state: "running", identity: "uid:uid-1" }]);
	expect(await ownership.get("red")).toMatchObject({ attempt: "interrupted", uid: "uid-1", claimUid: "claim-1" });
	await runtime.delete("red");
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
});

test("a same-name retry restores a reconciled provisional identity instead of forgetting it", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	fake.store(runtime.manifest("red", SIZE, "interrupted"));
	await ownership.set("red", { attempt: "interrupted", image: "gajae:test" });
	await expect(runtime.create("red", SIZE)).rejects.toThrow("red already exists");
	expect(await ownership.get("red")).toMatchObject({ attempt: "interrupted", uid: "uid-1" });
	expect(await runtime.list()).toEqual([{ name: "red", state: "running", identity: "uid:uid-1" }]);
});

test("reconciliation does not adopt a resource whose attempt marker differs", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	fake.store(runtime.manifest("red", SIZE, "other"));
	await ownership.set("red", { attempt: "ours", image: "gajae:test" });
	expect(await runtime.list()).toEqual([]);
	expect((await ownership.get("red"))?.uid).toBeUndefined();
	await expect(runtime.delete("red")).rejects.toThrow("not owned");
	expect(fake.sets.size).toBe(1);
});

test("listing does not disturb a kubernetes create that is still in flight", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	let release!: () => void;
	let entered!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	const started = new Promise<void>((resolve) => {
		entered = resolve;
	});
	const run: CommandRunner = async (command, stdin) => {
		const result = await fake.run(command, stdin);
		if (command[3] === "create") {
			entered();
			await gate;
		}
		return result;
	};
	const runtime = kube(run, ownership);
	const creating = runtime.create("red", SIZE);
	await started;
	const provisional = await ownership.get("red");
	expect(provisional?.uid).toBeUndefined();
	expect(await runtime.list()).toEqual([{ name: "red", state: "running", identity: "uid:uid-1" }]);
	release();
	expect(await creating).toBe("uid:uid-1");
	expect(await ownership.get("red")).toMatchObject({
		attempt: provisional?.attempt,
		uid: "uid-1",
		claimUid: "claim-1",
	});
});

test("a new kubernetes attempt never mounts a stale volume with the same gajae name", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	await runtime.create("red", SIZE);
	const staleName = [...fake.claims.keys()][0] ?? "";
	const staleClaim = fake.claims.get(staleName);
	fake.sets.delete("gajae-red");
	fake.pods.delete("gajae-red-0");
	const identity = await runtime.create("red", SIZE);
	expect(identity).toMatch(/^uid:/);
	expect(fake.claims.get(staleName)).toBe(staleClaim);
	expect(fake.claims.size).toBe(2);
	const newClaimName = [...fake.claims.keys()].find((name) => name !== staleName);
	expect(newClaimName).toBeDefined();
	expect(newClaimName).not.toBe(staleName);
	const pod = fake.pods.get("gajae-red-0") as {
		spec?: { volumes?: { persistentVolumeClaim?: { claimName?: string } }[] };
	};
	expect(pod.spec?.volumes?.[0]?.persistentVolumeClaim?.claimName).toBe(newClaimName);
});

test("kubernetes validation rejects a changed volume claim template", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake.run);
	await runtime.create("red", SIZE);
	const set = fake.sets.get("gajae-red") as {
		spec: { volumeClaimTemplates: { metadata: { name?: string } }[] };
	};
	const template = set.spec.volumeClaimTemplates[0];
	if (template?.metadata) template.metadata.name = "home-stale";
	await expect(runtime.verify("red")).rejects.toThrow("does not match");
});

test("a delayed kubernetes delete never removes a same-name replacement", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	await runtime.create("red", SIZE);
	const replacement = runtime.manifest("red", SIZE, "replacement");
	let replaced = false;
	const run: CommandRunner = async (command, stdin) => {
		if (!replaced && command[3] === "delete") {
			replaced = true;
			fake.sets.delete("gajae-red");
			fake.pods.delete("gajae-red-0");
			fake.claims.clear();
			fake.store(replacement);
		}
		return fake.run(command, stdin);
	};
	const delayed = new KubeRuntime(
		{ image: "gajae:test", namespace: "gajaes", kubectl: contextKubectl("prod"), ownership },
		run,
	);
	await expect(delayed.delete("red")).rejects.toThrow("Precondition failed");
	const replacementSet = fake.sets.get("gajae-red")?.metadata as { uid?: string } | undefined;
	expect(replacementSet?.uid).toBe("uid-2");
	expect(fake.claims.size).toBe(1);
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

test("an interrupted create reconciles its volume identity after a restart", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	await runtime.create("red", SIZE);
	const saved = await ownership.get("red");
	const stripped = { attempt: saved?.attempt ?? "", uid: saved?.uid ?? "", image: saved?.image ?? "gajae:test" };
	await ownership.set("red", stripped);
	expect((await ownership.get("red"))?.claimUid).toBeUndefined();

	const restarted = kube(fake.run, ownership);
	await expect(restarted.verify("red")).resolves.toBeUndefined();
	expect((await ownership.get("red"))?.claimUid).toBe("claim-1");

	await ownership.set("red", stripped);
	const restartedAgain = kube(fake.run, ownership);
	expect(await restartedAgain.list()).toEqual([{ name: "red", state: "running", identity: `uid:${saved?.uid}` }]);
	expect((await ownership.get("red"))?.claimUid).toBe("claim-1");
	await expect(restartedAgain.start("red")).resolves.toBeUndefined();
});

test("failed volume deletion stays visible and is reconciled before a new create", async () => {
	const fake = new FakeKube();
	const ownership = new MemoryOwnership();
	const runtime = kube(fake.run, ownership);
	await runtime.create("red", SIZE);
	const oldClaim = [...fake.claims.keys()][0] ?? "";
	const oldAttempt = (await ownership.get("red"))?.attempt;
	fake.failDeleteClaim = "claim delete refused";
	await expect(runtime.delete("red")).rejects.toThrow("claim delete refused");
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(1);

	const restarted = kube(fake.run, ownership);
	const listed = await restarted.list();
	expect(listed).toMatchObject([{ name: "red", state: "broken" }]);
	expect(listed[0]?.identity).toBeString();

	await expect(restarted.create("red", SIZE)).rejects.toThrow("claim delete refused");
	expect((await ownership.get("red"))?.attempt).toBe(oldAttempt);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(1);

	fake.failDeleteClaim = undefined;
	const identity = await restarted.create("red", SIZE);
	expect(identity).toMatch(/^uid:/);
	expect(fake.sets.size).toBe(1);
	expect(fake.claims.size).toBe(1);
	expect(fake.claims.has(oldClaim)).toBe(false);
});

test("runCommand passes stdin and reports the exit code", async () => {
	expect(await runCommand(["sh", "-c", "cat; exit 3"], "hello")).toEqual({
		exitCode: 3,
		stdout: "hello",
		stderr: "",
	});
});
