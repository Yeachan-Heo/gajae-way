import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Places } from "../src/places";
import { type CommandRunner, runCommand } from "../src/runtime";
import { assertSshTarget, sshCommand } from "../src/ssh";

const dirs: string[] = [];
afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function fixture(respond: (command: readonly string[]) => { exitCode: number; stdout?: string; stderr?: string }) {
	const dir = mkdtempSync(join(tmpdir(), "fleet-places-"));
	dirs.push(dir);
	const calls: (readonly string[])[] = [];
	const run: CommandRunner = async (command) => {
		calls.push(command);
		return { stdout: "", stderr: "", ...respond(command) };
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
