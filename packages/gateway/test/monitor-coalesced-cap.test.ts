import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

test("238 coalesced events are authored once in batches whose silent responses fit 16 KiB", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-coalesced-cap-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "coalesced-cap",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
		});
		const requests: string[][] = [];
		const responseBytes: number[] = [];
		const silentResponse = (eventIds: string[]) =>
			JSON.stringify(eventIds.map((eventId) => ({ eventId, note: "[SILENT]", deliver: false })));
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async (_id, text) => {
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("prompt has no event array");
				const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
				const eventIds = events.map(({ eventId }) => eventId);
				requests.push(eventIds);
				const response = silentResponse(eventIds);
				responseBytes.push(Buffer.byteLength(response, "utf8"));
				return response;
			},
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const submitted: string[] = [];
		for (let i = 0; i < 238; i++) submitted.push(propagator.submit(monitor.monitorId, "changed", { i }));
		// Even the minimum useful response exceeds the protocol cap without splitting.
		expect(Buffer.byteLength(silentResponse(submitted), "utf8")).toBeGreaterThan(16 * 1024);
		for (let attempt = 0; attempt < 400; attempt++) {
			const rows = database.monitors.eventRows();
			if (rows.length === submitted.length && rows.every((row) => row.stage === "authored_no_delivery")) break;
			await Bun.sleep(10);
		}
		await propagator.drain();

		expect(requests.length).toBeGreaterThan(1);
		for (const request of requests) expect(request.length).toBeGreaterThan(0);
		for (const bytes of responseBytes) expect(bytes).toBeLessThanOrEqual(16 * 1024);
		const handled = requests.flat();
		expect(handled).toHaveLength(238);
		expect(new Set(handled).size).toBe(238);
		expect([...handled].sort()).toEqual([...submitted].sort());
		const rows = database.monitors.eventRows();
		expect(rows).toHaveLength(238);
		for (const row of rows) {
			expect(row.stage).toBe("authored_no_delivery");
			expect(database.monitors.authoredOutput(row.event_id)).toBe("[SILENT]");
		}
		expect(database.outbox.rows()).toHaveLength(0);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
