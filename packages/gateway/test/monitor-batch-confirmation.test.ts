import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";

test("recovered coalesced confirmations retain every fact without regressing newer revisions", async () => {
	const directory = await mkdtemp(join(tmpdir(), "monitor-batch-confirmation-"));
	const path = join(directory, "gateway.db");
	let store: Store | undefined;
	try {
		store = await Store.open(path);
		const { monitorId } = new MonitorRegistry(store).add({
			name: "batch-confirmation",
			trigger: { kind: "webhook", route: "batch-confirmation" },
			eventTypes: ["status.changed"],
			changeOnlyPolicy: true,
		});
		const audience = "slack:channel:batch-confirmation";
		const admit = (deliveryId: string, facts: readonly (readonly [string, string])[]) => {
			const db = store!;
			return db.transaction((tx) => {
				const admitted = facts.filter(([key, revision]) =>
					db.outbox.reserveMonitorFact(tx, deliveryId, monitorId, audience, key, revision),
				);
				if (admitted.length) {
					expect(
						db.outbox.enqueue(tx, {
							deliveryId,
							turnId: deliveryId,
							originKey: audience,
							payloadJson: JSON.stringify({
								text: admitted.map(([key, revision]) => `${key}: ${revision}`).join("\n"),
							}),
						}),
					).toBe(true);
				}
				return admitted;
			});
		};
		const older = [
			["A", "v1"],
			["B", "v1"],
		] as const;
		const newer = [
			["A", "v2"],
			["C", "v1"],
		] as const;
		expect(admit("older-batch", older)).toEqual([...older]);
		expect(admit("newer-batch", newer)).toEqual([...newer]);
		store.close();
		store = undefined;
		store = await Store.open(path);
		for (const deliveryId of ["newer-batch", "older-batch"]) {
			const db = store;
			expect(db.transaction((tx) => db.outbox.confirm(tx, deliveryId))).toBe("transitioned");
		}
		// Reopening again proves confirmation persisted every pair, not just pending suppression.
		store.close();
		store = undefined;
		store = await Store.open(path);
		expect(
			admit("confirmed-repeats", [
				["A", "v2"],
				["B", "v1"],
				["C", "v1"],
			]),
		).toEqual([]);
		const db = store;
		expect(db.transaction((tx) => db.outbox.confirm(tx, "older-batch"))).toBe("already_terminal");
		expect(
			admit("repeat-after-duplicate-confirm", [
				["A", "v2"],
				["B", "v1"],
				["C", "v1"],
			]),
		).toEqual([]);
		// Last-confirmed revisions, not permanent fact history, determine future admission.
		expect(
			admit("changed-revisions", [
				["A", "v1"],
				["B", "v2"],
				["C", "v2"],
			]),
		).toEqual([
			["A", "v1"],
			["B", "v2"],
			["C", "v2"],
		]);
	} finally {
		store?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
