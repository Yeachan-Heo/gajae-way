import { expect, test } from "bun:test";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";

test("fact reservations roll back with enqueue and late confirms cannot regress newer facts", async () => {
	const store = await Store.open(":memory:");
	try {
		const { monitorId } = new MonitorRegistry(store).add({
			name: "changes",
			trigger: { kind: "webhook", route: "changes" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
		});
		const admit = (deliveryId: string, revision: string, originKey = "room") =>
			store.transaction((tx) => {
				if (!store.outbox.reserveMonitorFact(tx, deliveryId, monitorId, originKey, "build", revision)) return false;
				return store.outbox.enqueue(tx, { deliveryId, turnId: deliveryId, originKey, payloadJson: "{}" });
			});
		expect(() =>
			store.transaction((tx) => {
				expect(store.outbox.reserveMonitorFact(tx, "rollback", monitorId, "room", "build", "one")).toBe(true);
				throw new Error("abort");
			}),
		).toThrow("abort");
		expect(admit("first", "one")).toBe(true);
		expect(admit("repeat", "one")).toBe(false);
		expect(admit("other", "one", "another-room")).toBe(true);
		expect(admit("second", "two")).toBe(true);
		for (const id of ["second", "first"]) store.transaction((tx) => store.outbox.confirm(tx, id));
		expect(admit("same", "two")).toBe(false);
		expect(admit("regression", "one")).toBe(true);
	} finally {
		store.close();
	}
});
