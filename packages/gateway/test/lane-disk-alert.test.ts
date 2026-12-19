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
		expect(database.outbox.get(first?.deliveryId ?? "")).toBeDefined();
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
