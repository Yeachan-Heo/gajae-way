import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type LaneDiskAlertSnapshot, reconcileLaneDiskAlert } from "../src/ops/lane-disk-alert";
import { Store } from "../src/store";

const OWNER = {
	platform: "discord",
	kind: "channel",
	conversationId: "1508659103637966858",
} as const;

function snapshot(lowFreeDisk: boolean): LaneDiskAlertSnapshot {
	return {
		path: "/tmp/lanes",
		totalBytes: 1024,
		reclaimableBytes: 512,
		filesystemFreeBytes: lowFreeDisk ? 1 : 4096,
		filesystemTotalBytes: 8192,
		lowFreeDisk,
	};
}

test("a low-disk incident alerts once across restarts and re-arms after a healthy observation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-disk-alert-"));
	const databasePath = join(directory, "gateway.sqlite");
	const logs: string[] = [];
	let database: Store | undefined;
	try {
		database = await Store.open(databasePath);
		const first = reconcileLaneDiskAlert({
			database,
			disk: snapshot(true),
			owner: OWNER,
			log: (line) => logs.push(line),
		});
		expect(first).toBeDefined();
		expect(first?.deliveryId).toBeString();
		const stored = database.outbox.get(first?.deliveryId ?? "");
		expect(stored).toBeDefined();
		expect(JSON.stringify(JSON.parse(stored!.payloadJson))).not.toContain("/tmp/lanes");
		expect(JSON.stringify(JSON.parse(stored!.payloadJson))).toContain("free_bytes=1");
		expect(logs).toEqual([expect.stringContaining("lane_disk_low path=/tmp/lanes")]);
		expect(
			reconcileLaneDiskAlert({
				database,
				disk: snapshot(true),
				owner: OWNER,
				log: (line) => logs.push(line),
			}),
		).toBeUndefined();
		expect(logs).toHaveLength(1);
		database.close();
		database = undefined;

		// A gateway restart that still observes low disk does not page again.
		database = await Store.open(databasePath);
		expect(
			reconcileLaneDiskAlert({
				database,
				disk: snapshot(true),
				owner: OWNER,
				log: (line) => logs.push(line),
			}),
		).toBeUndefined();
		expect(logs).toHaveLength(1);

		// A healthy observation clears the incident latch; a later low disk is a new incident.
		expect(
			reconcileLaneDiskAlert({
				database,
				disk: snapshot(false),
				owner: OWNER,
				log: (line) => logs.push(line),
			}),
		).toBeUndefined();
		const next = reconcileLaneDiskAlert({
			database,
			disk: snapshot(true),
			owner: OWNER,
			log: (line) => logs.push(line),
		});
		expect(next).toBeDefined();
		expect(next?.deliveryId).not.toBe(first?.deliveryId);
		expect(logs).toHaveLength(2);
	} finally {
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a low-disk incident observed without an owner stays pending and alerts after restart once an owner exists", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-disk-alert-owner-"));
	const databasePath = join(directory, "gateway.sqlite");
	const logs: string[] = [];
	let database: Store | undefined;
	try {
		database = await Store.open(databasePath);
		expect(
			reconcileLaneDiskAlert({
				database,
				disk: snapshot(true),
				owner: undefined,
				log: (line) => logs.push(line),
			}),
		).toBeUndefined();
		expect(logs).toEqual([expect.stringContaining("lane_disk_low path=/tmp/lanes")]);
		database.close();
		database = undefined;

		// Restarting during the same incident lets a newly configured owner receive the alert.
		database = await Store.open(databasePath);
		const delivered = reconcileLaneDiskAlert({
			database,
			disk: snapshot(true),
			owner: OWNER,
			log: (line) => logs.push(line),
		});
		expect(delivered).toBeDefined();
		expect(delivered?.deliveryId).toBeString();
		expect(database.outbox.get(delivered?.deliveryId ?? "")).toBeDefined();
		expect(logs).toHaveLength(1);
		expect(
			reconcileLaneDiskAlert({
				database,
				disk: snapshot(true),
				owner: OWNER,
				log: (line) => logs.push(line),
			}),
		).toBeUndefined();
	} finally {
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("non-chat owner targets stay pending and do not suppress a later chat owner alert", async () => {
	for (const nonChat of [
		{ platform: "monitor", kind: "eventtype", conversationId: "monitor-low-disk" },
		{ platform: "work", kind: "task", conversationId: "work-low-disk" },
		{ platform: "loopback", kind: "loopback", conversationId: "loopback" },
	] as const) {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-disk-alert-nonchat-"));
		const databasePath = join(directory, "gateway.sqlite");
		const logs: string[] = [];
		let database: Store | undefined;
		try {
			database = await Store.open(databasePath);
			for (const owner of [nonChat, nonChat]) {
				expect(
					reconcileLaneDiskAlert({
						database,
						disk: snapshot(true),
						owner,
						log: (line) => logs.push(line),
					}),
				).toBeUndefined();
			}
			expect(database.outbox.rows()).toHaveLength(0);
			const delivered = reconcileLaneDiskAlert({
				database,
				disk: snapshot(true),
				owner: OWNER,
				log: (line) => logs.push(line),
			});
			expect(delivered).toBeDefined();
			expect(database.outbox.get(delivered?.deliveryId ?? "")).toBeDefined();
			expect(logs).toHaveLength(1);
			expect(
				reconcileLaneDiskAlert({
					database,
					disk: snapshot(true),
					owner: OWNER,
					log: (line) => logs.push(line),
				}),
			).toBeUndefined();
		} finally {
			database?.close();
			await rm(directory, { recursive: true, force: true });
		}
	}
});
