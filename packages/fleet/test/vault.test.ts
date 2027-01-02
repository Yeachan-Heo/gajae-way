import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type SecretStore, Vault } from "../src/vault";

const dirs: string[] = [];
afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function fixture() {
	const dir = mkdtempSync(join(tmpdir(), "fleet-vault-"));
	dirs.push(dir);
	const secrets = new Map<string, string>();
	const store: SecretStore = {
		get: async ({ name }) => secrets.get(name) ?? null,
		set: async ({ name, value }) => void secrets.set(name, value),
		delete: async ({ name }) => secrets.delete(name),
	};
	return { dir, secrets, store, vault: new Vault(join(dir, "state", "vault.json"), store) };
}

test("the index is private and never contains the secret", async () => {
	const { vault } = fixture();
	const entry = await vault.add("slack", " work ", "xoxb-very-secret", { gajae: "local/red", pending: true });
	expect(entry.label).toBe("work");
	expect(entry.gajae).toBe("local/red");
	expect(entry.pending).toBe(true);
	expect(readFileSync(vault.indexPath, "utf8")).not.toContain("xoxb-very-secret");
	expect(statSync(vault.indexPath).mode & 0o777).toBe(0o600);
	expect((await vault.reveal(entry.id)).secret).toBe("xoxb-very-secret");
});

test("update settles or detaches metadata without touching the secret", async () => {
	const { vault } = fixture();
	const entry = await vault.add("slack", "work", "xoxb-secret", { gajae: "local/red", pending: true });
	const settled = await vault.update(entry.id, { pending: false });
	expect(settled.gajae).toBe("local/red");
	expect(settled.pending).toBeUndefined();
	const detached = await vault.update(entry.id, { gajae: null, pending: false });
	expect(detached.gajae).toBeUndefined();
	expect((await vault.reveal(entry.id)).secret).toBe("xoxb-secret");
});

test("updateMany writes metadata atomically and rejects an unknown id without changes", async () => {
	const { vault } = fixture();
	const first = await vault.add("slack", "first", "secret-1", { gajae: "local/red", pending: true });
	const second = await vault.add("slack", "second", "secret-2", { gajae: "local/red", pending: true });
	await expect(
		vault.updateMany([
			{ id: first.id, pending: false },
			{ id: "missing", pending: false },
		]),
	).rejects.toThrow("no such credential");
	expect((await vault.list()).find((entry) => entry.id === first.id)?.pending).toBe(true);
	const updated = await vault.updateMany([
		{ id: first.id, gajae: null, pending: false },
		{ id: second.id, pending: false },
	]);
	expect(updated.find((entry) => entry.id === first.id)?.gajae).toBeUndefined();
	expect(updated.find((entry) => entry.id === second.id)?.pending).toBeUndefined();
});

test("concurrent additions are all kept", async () => {
	const { vault } = fixture();
	await Promise.all(["a", "b", "c"].map((label) => vault.add("discord", label, `token-${label}`)));
	expect((await vault.list()).map((entry) => entry.label).sort()).toEqual(["a", "b", "c"]);
});

test("a duplicate label is refused and does not block later writes", async () => {
	const { vault, secrets } = fixture();
	await vault.add("slack", "me", "first");
	await expect(vault.add("slack", "me", "second")).rejects.toThrow("already has");
	await vault.add("discord", "me", "third");
	expect([...secrets.values()]).toEqual(["first", "third"]);
});

test("a failed index write leaves no orphaned secret", async () => {
	const { dir, secrets, store } = fixture();
	writeFileSync(join(dir, "file"), "");
	const vault = new Vault(join(dir, "file", "vault.json"), store);
	await expect(vault.add("slack", "me", "secret")).rejects.toThrow();
	expect(secrets.size).toBe(0);
});

test("remove deletes both the secret and its entry", async () => {
	const { vault, secrets } = fixture();
	const entry = await vault.add("telegram", "bot", "token");
	await vault.remove(entry.id);
	expect(secrets.size).toBe(0);
	expect(await vault.list()).toEqual([]);
	await expect(vault.reveal(entry.id)).rejects.toThrow("no such credential");
});
