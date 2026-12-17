import { expect, test } from "bun:test";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";

test("confirmed history evicts the oldest admissions without releasing pending facts", async () => {
	const store = await Store.open(":memory:");
	try {
		const { monitorId } = new MonitorRegistry(store).add({
			name: "history",
			trigger: { kind: "webhook", route: "history" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
		});
		store.transaction((tx) => {
			for (const deliveryId of ["pending", "batch", "retry"]) {
				store.outbox.enqueue(tx, { deliveryId, turnId: deliveryId, originKey: "room", payloadJson: "{}" });
			}
			const reserve = (id: string, key: string) =>
				store.outbox.reserveMonitorFact(tx, id, monitorId, "room", key, "v1");
			expect(reserve("pending", "waiting")).toBe(true);
			for (let i = 0; i <= 4096; i++) reserve("batch", `key-${i}`);
			store.outbox.confirm(tx, "batch");
			expect(reserve("retry", "waiting")).toBe(false);
			expect(reserve("retry", "key-1")).toBe(false);
			expect(reserve("retry", "key-4096")).toBe(false);
			expect(reserve("retry", "key-0")).toBe(true);
		});
	} finally {
		store.close();
	}
});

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

test("expiry preserves delivery fact association for manual requeue and confirmation", async () => {
	const store = await Store.open(":memory:");
	try {
		const { monitorId } = new MonitorRegistry(store).add({
			name: "expiry-recovery",
			trigger: { kind: "webhook", route: "expiry-recovery" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
		});
		const admit = (deliveryId: string) =>
			store.transaction((tx) => {
				if (!store.outbox.reserveMonitorFact(tx, deliveryId, monitorId, "room", "build", "v1")) return false;
				return store.outbox.enqueue(tx, { deliveryId, turnId: deliveryId, originKey: "room", payloadJson: "{}" });
			});
		expect(admit("expired-delivery")).toBe(true);
		store.transaction((tx) => store.outbox.expireStale(tx, 0, Date.now() + 1_000));
		expect(store.outbox.get("expired-delivery")?.state).toBe("expired");
		store.transaction((tx) => store.outbox.requeue(tx, "expired-delivery"));
		expect(store.outbox.get("expired-delivery")?.state).toBe("pending");
		expect(store.transaction((tx) => store.outbox.confirm(tx, "expired-delivery"))).toBe("transitioned");
		expect(admit("identical-repeat")).toBe(false);
	} finally {
		store.close();
	}
});

test("a late requeued confirmation cannot override a newer confirmed revision", async () => {
	const store = await Store.open(":memory:");
	try {
		const { monitorId } = new MonitorRegistry(store).add({
			name: "late-requeue",
			trigger: { kind: "webhook", route: "late-requeue" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
		});
		const admit = (deliveryId: string, revision: string) =>
			store.transaction((tx) => {
				if (!store.outbox.reserveMonitorFact(tx, deliveryId, monitorId, "room", "build", revision)) return false;
				return store.outbox.enqueue(tx, { deliveryId, turnId: deliveryId, originKey: "room", payloadJson: "{}" });
			});
		expect(admit("older", "v1")).toBe(true);
		store.transaction((tx) => store.outbox.expireStale(tx, 0, Date.now() + 1_000));
		expect(admit("newer", "v2")).toBe(true);
		store.transaction((tx) => store.outbox.confirm(tx, "newer"));
		store.transaction((tx) => store.outbox.requeue(tx, "older"));
		expect(store.transaction((tx) => store.outbox.confirm(tx, "older"))).toBe("transitioned");
		expect(admit("repeat-v2", "v2")).toBe(false);
		expect(admit("return-to-v1", "v1")).toBe(true);
	} finally {
		store.close();
	}
});
