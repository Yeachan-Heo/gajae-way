import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertCustomApi } from "../src/brain";
import { Fleet } from "../src/fleet";
import { contextKubectl, KubeRuntime } from "../src/kube";
import { IdentityMismatchError, LeftoverGajaeError } from "../src/runtime";
import { FakeKube } from "./kube-fake";

const SIZE = { cpus: 2, memoryGiB: 4, diskGiB: 20 };

function kube(fake: FakeKube) {
	return new KubeRuntime({ image: "x", namespace: "gajaes", kubectl: contextKubectl("prod") }, fake.run);
}

function fleet(fake: FakeKube) {
	return new Fleet(kube(fake));
}

test("losing a race for a name never deletes the gajae that won it", async () => {
	const fake = new FakeKube();
	fake.failCreate = "create refused";
	await expect(fleet(fake).issue("red", "codex")).rejects.toThrow("create refused");
	expect(fake.sets.size).toBe(0);
	expect(fake.calls.some((call) => call[3] === "delete")).toBe(false);
});

test("a machine this issue made is removed when a later step fails", async () => {
	for (const step of ["rollout", "exec"]) {
		const fake = new FakeKube();
		if (step === "rollout") fake.failRollout = "rollout refused";
		else fake.failExec = "exec refused";
		await expect(fleet(fake).issue("red", "codex")).rejects.toThrow(`${step} refused`);
		expect(fake.sets.size).toBe(0);
		expect(fake.claims.size).toBe(0);
		expect(fake.calls.some((call) => call[3] === "delete")).toBe(true);
	}
});

test("a failed removal is reported with the original failure and only removes that identity", async () => {
	const fake = new FakeKube();
	fake.failExec = "exec refused";
	fake.failDelete = "delete refused";
	const runtime = kube(fake);
	const error = (await new Fleet(runtime).issue("red", "codex").catch((reason) => reason)) as Error;
	expect(error).toBeInstanceOf(LeftoverGajaeError);
	expect(error.message).toContain("exec refused");
	expect(error.message).toContain("still exists");
	expect(fake.sets.size).toBe(1);
	const identity = (error as LeftoverGajaeError).identity;
	expect(identity).toBeTruthy();

	fake.failDelete = undefined;
	await expect(runtime.delete("red", "another-machine")).rejects.toBeInstanceOf(IdentityMismatchError);
	expect(fake.sets.size).toBe(1);
	if (identity !== undefined) await runtime.delete("red", identity);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
});

test("an ambiguous create failure deletes the statefulset it accepted", async () => {
	const fake = new FakeKube();
	fake.failCreate = "connection reset by peer";
	fake.storeOnFailedCreate = true;
	expect(
		await fleet(fake)
			.issue("red", "codex")
			.catch((error: Error) => error.message),
	).toContain("connection reset by peer");
	expect(fake.calls.some((call) => call[3] === "delete")).toBe(true);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
});

test("an ambiguous create failure that cannot be cleaned up stays leftover until its identity is retried", async () => {
	const fake = new FakeKube();
	fake.failCreate = "connection reset by peer";
	fake.storeOnFailedCreate = true;
	fake.failDelete = "delete refused";
	const runtime = kube(fake);
	const error = await runtime.create("red", SIZE).catch((reason: Error) => reason);
	expect(error).toBeInstanceOf(LeftoverGajaeError);
	expect((error as LeftoverGajaeError).identity).toBeTruthy();
	expect(fake.sets.size).toBe(1);

	fake.failDelete = undefined;
	await expect(runtime.delete("red", "wrong")).rejects.toBeInstanceOf(IdentityMismatchError);
	expect(fake.sets.size).toBe(1);
	if (error instanceof LeftoverGajaeError && error.identity) await runtime.delete("red", error.identity);
	expect(fake.sets.size).toBe(0);
});

test("an ambiguous create failure whose lookup fails keeps its marker until later reconciliation", async () => {
	const fake = new FakeKube();
	fake.failCreate = "connection reset by peer";
	fake.storeOnFailedCreate = true;
	fake.failGetStatefulSet = "apiserver unavailable";
	const runtime = kube(fake);
	const error = await runtime.create("red", SIZE).catch((reason: Error) => reason);
	expect(error).toBeInstanceOf(LeftoverGajaeError);
	const identity = (error as LeftoverGajaeError).identity;
	expect(identity).toStartWith("attempt:");
	expect(fake.sets.size).toBe(1);
	// Dismissing it fails while the cluster cannot be asked, so the row stays.
	await expect(runtime.delete("red", identity)).rejects.toThrow("apiserver unavailable");

	fake.failGetStatefulSet = undefined;
	expect(await runtime.list()).toEqual([{ name: "red", state: "running", identity: "uid:uid-1" }]);
	await expect(runtime.exec("red", ["cat"], "s3cret")).resolves.toMatchObject({ exitCode: 0 });
	await expect(runtime.delete("red", "uid:forged")).rejects.toBeInstanceOf(IdentityMismatchError);
	await expect(runtime.delete("red", "attempt:forged")).rejects.toBeInstanceOf(IdentityMismatchError);
	expect(fake.sets.size).toBe(1);

	await runtime.delete("red", identity);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
	// Nothing is left to remove, so a repeated dismissal settles.
	await runtime.delete("red", identity);
});

test("an ambiguous create keeps its marker for a commit after the last lookup", async () => {
	const fake = new FakeKube();
	fake.failCreate = "connection reset by peer";
	const runtime = kube(fake);
	const error = await runtime.create("red", SIZE).catch((reason: Error) => reason);
	expect(error).toBeInstanceOf(LeftoverGajaeError);
	const identity = (error as LeftoverGajaeError).identity;
	expect(identity).toStartWith("attempt:");
	const attempt = identity?.slice("attempt:".length) ?? "";
	expect(await runtime.ownership.get("red")).toMatchObject({ attempt });
	expect((await runtime.ownership.get("red"))?.uid).toBeUndefined();
	expect(fake.sets.size).toBe(0);

	// The API server accepts the create after the bounded lookups all returned NotFound.
	fake.store(runtime.manifest("red", SIZE, attempt));
	const restarted = new KubeRuntime(
		{ image: "x", namespace: "gajaes", kubectl: contextKubectl("prod"), ownership: runtime.ownership },
		fake.run,
	);
	expect(await restarted.list()).toEqual([{ name: "red", state: "running", identity: "uid:uid-1" }]);
	expect((await runtime.ownership.get("red"))?.claimUid).toBe("claim-1");
	await restarted.delete("red");
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
});

test("an ambiguous create failure rechecks a commit that lands after the first lookup", async () => {
	const fake = new FakeKube();
	fake.failCreate = "connection reset by peer";
	fake.storeOnFailedCreate = true;
	fake.failGetStatefulSet = 'Error from server (NotFound): statefulsets.apps "gajae-red" not found';
	fake.failGetStatefulSetTimes = 1;
	const runtime = kube(fake);
	const error = (await runtime.create("red", SIZE).catch((reason) => reason)) as Error;
	expect(error).toBeInstanceOf(Error);
	expect(error.message).toContain("connection reset by peer");
	expect(error).not.toBeInstanceOf(LeftoverGajaeError);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(0);
	expect(fake.calls.some((call) => call[3] === "delete")).toBe(true);
});

test("creating over an existing owned name does not forget its identity", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	await runtime.create("red", SIZE);
	const before = (await runtime.list())[0]?.identity;
	// An ambiguous failure would leave only the new attempt's marker, so the live
	// gajae has to be refused before the create is sent.
	fake.failCreate = "error: the connection was reset";
	await expect(runtime.create("red", SIZE)).rejects.toThrow("red already exists");
	expect((await runtime.list())[0]?.identity).toBe(before);
	expect(fake.sets.size).toBe(1);
});

test("a definite AlreadyExists conflict never deletes the existing resource", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	fake.store(runtime.manifest("red", SIZE, "someone-else"));
	const existing = fake.sets.get("gajae-red")?.metadata as { uid?: string } | undefined;
	fake.failCreate = 'Error from server (AlreadyExists): statefulsets.apps "gajae-red" already exists';
	await expect(runtime.create("red", SIZE)).rejects.toThrow("AlreadyExists");
	expect(fake.sets.size).toBe(1);
	expect((fake.sets.get("gajae-red")?.metadata as { uid?: string } | undefined)?.uid).toBe(existing?.uid);
	expect(fake.calls.some((call) => call[3] === "delete")).toBe(false);
	expect(await runtime.list()).toEqual([]);
});

test("an unowned workload is never listed, executed in, or deleted", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	const fleetRuntime = new Fleet(runtime);
	// A principal with create rights in the shared namespace plants a matching workload.
	fake.store(runtime.manifest("red", SIZE, "forged"));
	expect(await runtime.list()).toEqual([]);
	await expect(runtime.exec("red", ["cat"], "s3cret")).rejects.toThrow("not owned");
	expect(fake.calls.some((call) => call[3] === "exec")).toBe(false);
	await expect(fleetRuntime.connect("red", { platform: "telegram", token: "s3cret" })).rejects.toThrow("not owned");
	expect(fake.calls.some((call) => call[3] === "exec")).toBe(false);
	await expect(runtime.delete("red")).rejects.toThrow("not owned");
	expect(fake.sets.size).toBe(1);
	expect(fake.calls.some((call) => call[3] === "delete")).toBe(false);
});

test("a pre-existing unowned volume blocks credentials and inspection", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	await runtime.create("red", SIZE);
	const claim = [...fake.claims.values()][0] as { metadata: { uid: string } };
	claim.metadata.uid = "attacker-volume";
	await expect(runtime.exec("red", ["cat"], "s3cret")).rejects.toThrow("volume is not owned");
	expect(fake.calls.some((call) => call[3] === "exec")).toBe(false);
	await expect(new Fleet(runtime).connect("red", { platform: "telegram", token: "s3cret" })).rejects.toThrow(
		"volume is not owned",
	);
	expect(fake.calls.some((call) => call[3] === "exec")).toBe(false);
});

test("delete removes a proven orphan volume when its statefulset is already gone", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	const identity = await runtime.create("red", SIZE);
	fake.sets.delete("gajae-red");
	fake.pods.delete("gajae-red-0");
	const claim = [...fake.claims.values()][0] as { metadata: { uid: string } };
	claim.metadata.uid = "replacement-volume";
	await expect(runtime.delete("red", identity)).rejects.toThrow("volume is not owned");
	expect(fake.claims.size).toBe(1);
	claim.metadata.uid = "claim-1";
	await runtime.delete("red", identity);
	expect(fake.claims.size).toBe(0);
});

test("cleanup of an owned statefulset with a mismatched volume leaves the volume untouched", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	const identity = await runtime.create("red", SIZE);
	const claim = [...fake.claims.values()][0] as { metadata: { uid: string } };
	claim.metadata.uid = "old-volume";
	await runtime.delete("red", identity);
	expect(fake.sets.size).toBe(0);
	expect(fake.claims.size).toBe(1);
	expect(await runtime.list()).toEqual([]);
});

test("a replaced statefulset with the same name is not treated as the fleet's", async () => {
	const fake = new FakeKube();
	const runtime = kube(fake);
	await runtime.create("red", SIZE);
	expect((await runtime.list()).map(({ name }) => name)).toEqual(["red"]);
	const replaced = runtime.manifest("red", SIZE, "forged");
	fake.store(replaced);
	// store overwrote the object with a new uid and a different attempt marker.
	expect(await runtime.list()).toEqual([]);
	await expect(runtime.verify("red")).rejects.toThrow();
});

test("plain HTTP is accepted only for an API on this computer", () => {
	const api = { format: "openai-completions", apiKey: "k" } as const;
	for (const host of ["localhost:1234", "127.0.0.1", "[::1]:80", "host.lima.internal:4555"])
		assertCustomApi({ ...api, baseUrl: `http://${host}/v1` });
	for (const host of ["llm.example.com", "192.168.0.5:8000", "localhost.evil.test"])
		expect(() => assertCustomApi({ ...api, baseUrl: `http://${host}/v1` })).toThrow("https://");
});

test.if(process.platform === "darwin" && process.arch === "arm64")(
	"an install that fails during the swap keeps the previous app",
	async () => {
		const dir = mkdtempSync(join(tmpdir(), "install-app-"));
		const bin = join(dir, "bin");
		const apps = join(dir, "apps");
		mkdirSync(join(apps, "Gajae.app"), { recursive: true });
		mkdirSync(bin);
		writeFileSync(join(apps, "Gajae.app", "version"), "old");
		const stubs: Record<string, string> = {
			curl: "exit 0",
			codesign: "exit 0",
			pgrep: "exit 1",
			open: "exit 0",
			ditto: 'mkdir -p "$4/Gajae.app"',
			// Refuses only the move that puts the new app in place.
			mv: 'case "$1" in */.gajae-install-*/Gajae.app) exit 1 ;; esac; exec /bin/mv "$@"',
		};
		for (const [name, body] of Object.entries(stubs))
			writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
		const child = Bun.spawn(["sh", join(import.meta.dir, "../../../scripts/install-app.sh")], {
			env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GAJAE_APP_DIR: apps },
			stdout: "ignore",
			stderr: "ignore",
		});
		expect(await child.exited).not.toBe(0);
		expect(readFileSync(join(apps, "Gajae.app", "version"), "utf8")).toBe("old");
		expect(readdirSync(apps)).toEqual(["Gajae.app"]);
		rmSync(dir, { recursive: true, force: true });
	},
	30_000,
);
