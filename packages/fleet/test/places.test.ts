import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { tryLockFile } from "@gajae-gateway/home";
import { Places } from "../src/places";
import { type CommandRunner, runCommand } from "../src/runtime";
import { assertSshTarget, sshCommand } from "../src/ssh";

const dirs: string[] = [];
afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

type FixtureResponse = { exitCode: number; stdout?: string; stderr?: string };

function fixture(respond: (command: readonly string[]) => FixtureResponse | Promise<FixtureResponse>) {
	const dir = mkdtempSync(join(tmpdir(), "fleet-places-"));
	dirs.push(dir);
	const calls: (readonly string[])[] = [];
	const run: CommandRunner = async (command) => {
		calls.push(command);
		return { stdout: "", stderr: "", ...(await respond(command)) };
	};
	const path = join(dir, "places.json");
	return { calls, path, run, places: new Places(path, undefined, run) };
}

test("ssh targets cannot smuggle options or commands", () => {
	for (const target of ["ubuntu@203.0.113.10", "root@vm.example.com:2222", "my-alias"]) assertSshTarget(target);
	for (const target of ["-oProxyCommand=x", "a@-b", "a b", "a@b;id", "a@b:port", ""])
		expect(() => assertSshTarget(target)).toThrow("must look like");
	expect(sshCommand("root@vm:2222", ["id"])).toContain("-p2222");
});

test("arguments survive the remote shell unchanged", async () => {
	const args = ["a b", "it's", "$HOME;`id`", "line\nbreak", ""];
	const remote = sshCommand("vm", ["printf", "[%s]", ...args]).at(-1) as string;
	expect((await runCommand(["sh", "-c", remote])).stdout).toBe(args.map((argument) => `[${argument}]`).join(""));
});

test("a prepared server is saved and runs kubectl over ssh", async () => {
	const { calls, path, places, run } = fixture(() => ({ exitCode: 0, stdout: '{"items":[]}' }));
	await places.add({ kind: "server", target: "ubuntu@vm" });
	await Bun.sleep(20);
	const [place] = await new Places(path, undefined, run).list();
	expect(place).toMatchObject({ kind: "server", target: "ubuntu@vm", state: "ready" });
	expect(await (await places.fleet(place?.id ?? "")).list()).toEqual([]);
	expect(calls.at(-1)?.at(-1)).toContain("'sudo' '-n' 'k3s' 'kubectl' '--namespace=gajaes'");
	await expect(places.add({ kind: "server", target: "ubuntu@vm" })).rejects.toThrow("already added");
	await places.remove(place?.id ?? "");
	expect(await places.list()).toEqual([]);
});

test("ssh refuses unknown host keys and explains how to trust them first", async () => {
	const command = sshCommand("ubuntu@vm", ["id"]);
	expect(command).toContain("-oStrictHostKeyChecking=yes");
	expect(command.join(" ")).not.toContain("accept-new");
	const { places } = fixture(() => ({
		exitCode: 255,
		stderr:
			"No ED25519 host key is known for vm and you have requested strict checking.\nHost key verification failed.",
	}));
	await places.add({ kind: "server", target: "ubuntu@vm" });
	await Bun.sleep(20);
	const [failed] = await places.list();
	expect(failed?.state).toBe("failed");
	expect(failed?.error).toContain("ssh ubuntu@vm");
	expect(failed?.error).toContain("fingerprint");
	expect(failed?.error).toContain("retry");
	expect(failed?.error).not.toContain("ssh-copy-id");
	await places.remove(failed?.id ?? "");
});

test("host-key guidance uses OpenSSH syntax for custom ports", async () => {
	const { places } = fixture(() => ({
		exitCode: 255,
		stderr:
			"No ED25519 host key is known for vm and you have requested strict checking.\nHost key verification failed.",
	}));
	await places.add({ kind: "server", target: "root@vm:2222" });
	await Bun.sleep(20);
	const [failed] = await places.list();
	expect(failed?.state).toBe("failed");
	expect(failed?.error).toContain("ssh -p 2222 root@vm");
	expect(failed?.error).not.toContain("ssh root@vm:2222");
	await places.remove(failed?.id ?? "");
});

test("a server that refuses the key is not saved and says what to run", async () => {
	const { places } = fixture(() => ({ exitCode: 255, stderr: "ubuntu@vm: Permission denied (publickey)." }));
	await places.add({ kind: "server", target: "ubuntu@vm" });
	await Bun.sleep(20);
	const [failed] = await places.list();
	expect(failed?.state).toBe("failed");
	expect(failed?.error).toContain("ssh-copy-id ubuntu@vm");
	await places.remove(failed?.id ?? "");
	expect(await places.list()).toEqual([]);
});

test("a cluster gets its namespace only when it is missing", async () => {
	const { calls, places } = fixture((command) => ({ exitCode: command.includes("get") ? 1 : 0 }));
	await places.add({ kind: "kube", target: "prod" });
	await Bun.sleep(20);
	expect(calls.at(-1)).toEqual(["kubectl", "--context=prod", "create", "namespace", "gajaes"]);
	expect((await places.list())[0]?.state).toBe("ready");
});

test("places updates wait on the cross-process file lock", async () => {
	const { path, places, run } = fixture((command) => ({ exitCode: command.includes("get") ? 1 : 0 }));
	const lock = await tryLockFile(`${path}.lock`);
	expect(lock).toBeDefined();
	let settled = false;
	const adding = places.add({ kind: "kube", target: "alpha" }).then(() => {
		settled = true;
	});
	await Bun.sleep(30);
	expect(settled).toBe(false);
	await lock?.release();
	await adding;
	for (let attempt = 0; attempt < 100; attempt += 1) {
		if ((await places.list()).some((place) => place.target === "alpha" && place.state === "ready")) break;
		await Bun.sleep(10);
	}
	expect(await new Places(path, undefined, run).list()).toMatchObject([
		{ kind: "kube", target: "alpha", state: "ready" },
	]);
});

test("updates from separate Places instances are all kept", async () => {
	let creating = 0;
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	const { path, run } = fixture(async (command) => {
		if (command.includes("get")) return { exitCode: 1 };
		if (command.includes("create")) {
			creating += 1;
			if (creating === 2) release();
			await gate;
		}
		return { exitCode: 0 };
	});
	const first = new Places(path, undefined, run);
	const second = new Places(path, undefined, run);
	await Promise.all([first.add({ kind: "kube", target: "alpha" }), second.add({ kind: "kube", target: "beta" })]);
	let listed = await new Places(path, undefined, run).list();
	for (let attempt = 0; attempt < 100; attempt += 1) {
		if (listed.length === 2 && listed.every((place) => place.state === "ready")) break;
		await Bun.sleep(10);
		listed = await new Places(path, undefined, run).list();
	}
	expect(listed.map((place) => place.target).sort()).toEqual(["alpha", "beta"]);
	expect(listed.every((place) => place.state === "ready")).toBe(true);
});

test("places added at the same time are all kept", async () => {
	let creating = 0;
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	const { path, places, run } = fixture(async (command) => {
		if (command.includes("get")) return { exitCode: 1 };
		if (command.includes("create")) {
			creating += 1;
			if (creating === 2) release();
			await gate;
		}
		return { exitCode: 0 };
	});
	await Promise.all([places.add({ kind: "kube", target: "alpha" }), places.add({ kind: "kube", target: "beta" })]);
	for (let attempt = 0; attempt < 100; attempt += 1) {
		if ((await places.list()).every((place) => place.state !== "preparing")) break;
		await Bun.sleep(10);
	}
	const listed = await new Places(path, undefined, run).list();
	expect(listed.map((place) => place.target).sort()).toEqual(["alpha", "beta"]);
	expect(listed.every((place) => place.state === "ready")).toBe(true);
});
