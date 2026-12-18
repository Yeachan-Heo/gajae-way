import { afterEach, expect, test } from "bun:test";
import { createHash, createHmac } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { submitCheckpoint } from "../src/monitors/runtime";
import { startWebhook } from "../src/monitors/triggers/webhook";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function fixture(auth: "bearer" | "hmac" | "none" = "bearer", continuousCoverage = false) {
	const directory = await mkdtemp(join(tmpdir(), "webhook-idempotency-"));
	const path = join(directory, "gateway.db");
	let database = await Store.open(path);
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "hook",
		trigger: { kind: "webhook", route: "ignored" },
		eventTypes: ["changed"],
		continuousCoverage,
	});
	const other = registry.add({
		name: "other",
		trigger: { kind: "webhook", route: "ignored" },
		eventTypes: ["changed"],
	});
	let admitted = 0;
	const pipeline = () =>
		new MonitorPropagator({
			database,
			registry: new MonitorRegistry(database),
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "event-session" }),
				respond: async () => "[SILENT]",
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: (event) => {
				if (event.stage === "admitted") admitted++;
			},
		});
	let propagator = pipeline();
	const serve = () =>
		startWebhook({
			port: 0,
			monitors: () =>
				[monitor, other].map((item, index) => ({
					monitorId: item.monitorId,
					route: index ? "other" : "test",
					eventType: "changed",
					...(auth === "none" ? {} : { auth: { kind: auth, secret: "secret" } }),
				})),
			submit: (id, type, payload, key) => propagator.submit(id, type, payload, key),
			lookup: (id, key) => propagator.webhookReceipt(id, key),
		});
	let server = serve();
	cleanups.push(async () => {
		server.stop(true);
		await propagator.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	});
	return {
		get database() {
			return database;
		},
		get admitted() {
			return admitted;
		},
		monitorId: monitor.monitorId,
		async request(key?: string, body = '{"revision":1}', method = "POST", route = "test", authorized = true) {
			const headers: Record<string, string> = {};
			if (key !== undefined) headers["idempotency-key"] = key;
			if (authorized && auth === "bearer") headers.authorization = "Bearer secret";
			if (authorized && auth === "hmac") {
				const timestamp = String(Date.now() / 1000);
				const nonce = crypto.randomUUID();
				const scope = key === undefined ? "" : `${JSON.stringify([method, `/hook/${route}`, key])}.`;
				headers["x-gajaeway-timestamp"] = timestamp;
				headers["x-gajaeway-nonce"] = nonce;
				headers["x-gajaeway-signature"] = createHmac("sha256", "secret")
					.update(`${timestamp}.${nonce}.${scope}${method === "GET" ? "" : body}`)
					.digest("hex");
			}
			return fetch(`http://127.0.0.1:${server.port}/hook/${route}`, {
				method,
				headers,
				...(method === "GET" ? {} : { body }),
			});
		},
		async restart() {
			server.stop(true);
			await propagator.drain();
			database.close();
			database = await Store.open(path);
			propagator = pipeline();
			server = serve();
		},
	};
}

test("duplicate key returns original admission receipt without a second fire", async () => {
	const f = await fixture();
	const first = await f.request("revision-1");
	expect(first.status).toBe(202);
	const receipt = await first.json();
	expect(receipt).toEqual({ eventId: expect.any(String), state: "admitted" });
	expect(await (await f.request("revision-1")).json()).toEqual(receipt);
	expect(f.database.monitors.eventRows()).toHaveLength(1);
	expect(f.admitted).toBe(1);
});

test("restart and lost response preserve dedup and authenticated lookup", async () => {
	const f = await fixture();
	expect((await f.request("revision-1", "", "GET")).status).toBe(404);
	await f.request("revision-1"); // The caller never persists the response.
	const eventId = f.database.monitors.eventRows()[0]?.event_id;
	await f.restart();
	const receipt = { eventId, state: "admitted" };
	expect(await (await f.request("revision-1", "", "GET")).json()).toEqual(receipt);
	expect(await (await f.request("revision-1")).json()).toEqual(receipt);
	expect(f.database.monitors.eventRows()).toHaveLength(1);
	expect(f.admitted).toBe(1);
});

test("conflicting payload rejected; canonical object order is equivalent; distinct keys admit", async () => {
	const f = await fixture();
	const first = await (await f.request("one", '{"a":1,"b":{"y":2,"x":3}}')).json();
	expect(await (await f.request("one", '{ "b": {"x":3,"y":2}, "a":1 }')).json()).toEqual(first);
	expect((await f.request("one", '{"a":2}')).status).toBe(409);
	expect((await f.request("two", '{"a":2}')).status).toBe(202);
	expect(f.database.monitors.eventRows()).toHaveLength(2);
});

test("concurrent same-key requests admit once", async () => {
	const f = await fixture();
	const responses = await Promise.all(Array.from({ length: 20 }, () => f.request("concurrent")));
	for (const response of responses) expect(response.status).toBe(202);
	const receipts = await Promise.all(responses.map((response) => response.json()));
	expect(new Set(receipts.map((receipt) => (receipt as { eventId: string }).eventId)).size).toBe(1);
	expect(f.database.monitors.eventRows()).toHaveLength(1);
	expect(f.admitted).toBe(1);
});

test("monitor scope and authentication isolate receipts", async () => {
	const f = await fixture();
	const first = await (await f.request("same")).json();
	expect((await f.request("same", "", "GET", "other")).status).toBe(404);
	const other = await (await f.request("same", undefined, "POST", "other")).json();
	expect((other as { eventId: string }).eventId).not.toBe((first as { eventId: string }).eventId);
	for (const method of ["GET", "POST"])
		expect((await f.request("same", undefined, method, "test", false)).status).toBe(401);
	expect(f.database.monitors.eventRows()).toHaveLength(2);
});

test("keyed mode requires auth even on loopback; keyless behavior remains unchanged", async () => {
	const f = await fixture("none");
	for (const method of ["GET", "POST"]) expect((await f.request("key", undefined, method)).status).toBe(401);
	for (let i = 0; i < 2; i++) {
		const response = await f.request();
		expect(response.status).toBe(202);
		expect(await response.text()).toBe("");
	}
	expect(f.database.monitors.eventRows()).toHaveLength(2);
	expect((await f.request(undefined, "", "GET")).status).toBe(404);
});

test("HMAC receipt lookups forbid caching across keys, including misses and errors", async () => {
	const f = await fixture("hmac");
	await f.request("signed");
	const responses = [
		await f.request("signed", "", "GET"),
		await f.request("missing", "", "GET"),
		await f.request("signed", "", "GET", "test", false),
		await f.request("invalid key", "", "GET"),
	];
	expect(responses.map((response) => response.status)).toEqual([200, 404, 401, 400]);
	expect(responses.map((response) => response.headers.get("cache-control"))).toEqual([
		"no-store",
		"no-store",
		"no-store",
		"no-store",
	]);
});

test("HMAC keyed admission and lookup use scoped signatures; keyless HMAC unchanged", async () => {
	const f = await fixture("hmac");
	const receipt = await (await f.request("signed")).json();
	expect(await (await f.request("signed", "", "GET")).json()).toEqual(receipt);
	expect(await (await f.request("signed")).json()).toEqual(receipt);
	expect((await f.request()).status).toBe(202);
	expect(f.database.monitors.eventRows()).toHaveLength(2);
});

test("invalid keys fail closed without admission", async () => {
	const f = await fixture();
	for (const key of ["", "x".repeat(257), "has space"]) expect((await f.request(key)).status).toBe(400);
	expect(f.database.monitors.eventRows()).toHaveLength(0);
});

test("invalid coverage bounds return 400 without an event or receipt and allow corrected admission", async () => {
	const f = await fixture("bearer", true);
	const from = "2026-12-01T01:00:00.000Z";
	const to = "2026-12-01T02:00:00.000Z";
	for (const coverage of [
		undefined,
		null,
		{ from },
		{ from: 1, to },
		{ from: "2026-12-01T01:00:00Z", to },
		{ from: "2026-02-30T01:00:00.000Z", to },
		{ from, to: from },
		{ from: to, to: from },
	]) {
		const body = JSON.stringify({ coverage });
		for (const key of ["coverage-retry", undefined]) {
			const response = await f.request(key, body);
			expect(response.status).toBe(400);
			expect(await response.text()).toContain("coverage");
		}
		expect((await f.request("coverage-retry", "", "GET")).status).toBe(404);
		expect(f.database.monitors.webhookReceipt(f.monitorId, "coverage-retry")).toBeUndefined();
		expect(f.database.monitors.eventRows()).toHaveLength(0);
		expect(f.database.monitors.coverage(f.monitorId).pending).toHaveLength(0);
		expect(f.admitted).toBe(0);
	}
	const corrected = JSON.stringify({ coverage: { from, to } });
	const response = await f.request("coverage-retry", corrected);
	expect(response.status).toBe(202);
	const receipt = await response.json();
	expect(await (await f.request("coverage-retry", "", "GET")).json()).toEqual(receipt);
	const ledger = f.database.monitors.coverage(f.monitorId);
	expect(ledger.pending).toHaveLength(1);
	expect(ledger.pending[0]?.interval).toEqual({ from, to });
	const duplicate = await f.request("coverage-retry", corrected);
	expect(duplicate.status).toBe(202);
	expect(await duplicate.json()).toEqual(receipt);
	expect(f.database.monitors.coverage(f.monitorId)).toEqual(ledger);
	expect(f.database.monitors.eventRows()).toHaveLength(1);
	expect(f.admitted).toBe(1);
});

test("transaction failure rolls back both receipt and event and permits a safe retry", async () => {
	const f = await fixture();
	const row = {
		eventId: "rolled-back",
		monitorId: f.monitorId,
		eventType: "changed",
		payloadJson: '{"revision":1}',
		firedAt: new Date().toISOString(),
	};
	expect(() =>
		f.database.transaction((tx) => {
			f.database.monitors.webhookAdmit(tx, "rollback", row);
			throw new Error("before commit");
		}),
	).toThrow("before commit");
	expect(f.database.monitors.eventGet(row.eventId)).toBeUndefined();
	expect((await f.request("rollback", "", "GET")).status).toBe(404);
	expect((await f.request("rollback")).status).toBe(202);
	expect(f.database.monitors.eventRows()).toHaveLength(1);
});

for (const boundary of ["before-admission", "before-commit", "after-commit"] as const) {
	test(`process death ${boundary} preserves atomic admission and receipt`, async () => {
		const directory = await mkdtemp(join(tmpdir(), "webhook-crash-"));
		const path = join(directory, "gateway.db");
		cleanups.push(() => rm(directory, { recursive: true, force: true }));
		const database = await Store.open(path);
		const monitor = new MonitorRegistry(database).add({
			name: "crash",
			trigger: { kind: "webhook", route: "ignored" },
			eventTypes: ["changed"],
		});
		database.close();
		const row = {
			eventId: "crash-event",
			monitorId: monitor.monitorId,
			eventType: "changed",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		};
		const script = `
			import { Store } from ${JSON.stringify(join(import.meta.dir, "../src/store"))};
			const db = await Store.open(${JSON.stringify(path)});
			if (${JSON.stringify(boundary)} === "before-admission") process.exit(31);
			db.transaction(tx => {
				db.monitors.webhookAdmit(tx, "crash", ${JSON.stringify(row)});
				if (${JSON.stringify(boundary)} === "before-commit") process.exit(31);
			});
			process.exit(31);
		`;
		const process = Bun.spawn([Bun.which("bun") ?? "bun", "-e", script], { stdout: "pipe", stderr: "pipe" });
		expect(await process.exited).toBe(31);
		const reopened = await Store.open(path);
		try {
			const committed = boundary === "after-commit";
			expect(reopened.monitors.eventRows()).toHaveLength(committed ? 1 : 0);
			expect(reopened.monitors.webhookReceipt(monitor.monitorId, "crash")).toEqual(
				committed ? { eventId: row.eventId, state: "admitted" } : undefined,
			);
			const retry = reopened.transaction((tx) =>
				reopened.monitors.webhookAdmit(tx, "crash", { ...row, eventId: "retry-event" }),
			);
			expect(retry.created).toBe(!committed);
			expect(retry.eventId).toBe(committed ? row.eventId : "retry-event");
			expect(reopened.monitors.eventRows()).toHaveLength(1);
		} finally {
			reopened.close();
		}
	});
}

test("HMAC cannot substitute the method, route or key, or reuse a nonce", async () => {
	let admissions = 0;
	const server = startWebhook({
		port: 0,
		monitors: () =>
			["one", "two"].map((route) => ({
				monitorId: route,
				route,
				eventType: "changed",
				auth: { kind: "hmac", secret: "secret" },
			})),
		submit: () => {
			admissions++;
			return "receipt";
		},
		lookup: () => ({ eventId: "receipt", state: "admitted" }),
	});
	try {
		const timestamp = String(Date.now() / 1000);
		const nonce = "unique";
		const signature = createHmac("sha256", "secret")
			.update(`${timestamp}.${nonce}.${JSON.stringify(["POST", "/hook/one", "original"])}.{}`)
			.digest("hex");
		const headers = {
			"x-gajaeway-timestamp": timestamp,
			"x-gajaeway-nonce": nonce,
			"x-gajaeway-signature": signature,
			"idempotency-key": "original",
		};
		const request = (method = "POST", route = "one", key = "original") =>
			fetch(`http://127.0.0.1:${server.port}/hook/${route}`, {
				method,
				headers: { ...headers, "idempotency-key": key },
				...(method === "POST" ? { body: "{}" } : {}),
			});
		expect((await request("POST", "one", "substitute")).status).toBe(401);
		expect((await request("POST", "two")).status).toBe(401);
		expect((await request("GET")).status).toBe(401);
		expect((await request()).status).toBe(202);
		expect((await request()).status).toBe(401);
		expect(admissions).toBe(1);
	} finally {
		server.stop(true);
	}
});

test("native checkpoint receipts are isolated from webhook idempotency receipts", async () => {
	const directory = await mkdtemp(join(tmpdir(), "native-receipt-scope-"));
	cleanups.push(() => rm(directory, { recursive: true, force: true }));
	const database = await Store.open(join(directory, "gateway.db"));
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "webhook-to-native",
			trigger: { kind: "webhook", route: "ignored" },
			eventTypes: ["changed"],
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "event-session" }),
				respond: async () => "[SILENT]",
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const source = "batch";
		const key = createHash("sha256")
			.update(JSON.stringify(["script", source]))
			.digest("hex");
		propagator.submit(monitor.monitorId, "changed", { revision: 1 }, `native:${key}`);
		const webhookReceipt = database.monitors.webhookReceipt(monitor.monitorId, `native:${key}`);
		expect(webhookReceipt).toBeDefined();
		const updated = registry.update({
			monitorId: monitor.monitorId,
			continuousCoverage: true,
			trigger: {
				kind: "script",
				command: ["poll"],
				intervalMs: 60_000,
				coverageCheckpoints: [{ source, from: "2030-12-01T00:00:00.000Z", to: "2030-12-01T01:00:00.000Z" }],
			},
		});
		if (!updated) throw new Error("expected updated monitor");
		const eventId = submitCheckpoint(registry, propagator, updated, source);
		expect(eventId).toBeTruthy();
		expect(eventId).not.toBe(webhookReceipt?.eventId);
		expect(database.monitors.eventRows()).toHaveLength(2);
		expect(database.monitors.coverage(monitor.monitorId).pending).toHaveLength(1);
		expect(database.monitors.webhookReceipt(monitor.monitorId, `native:${key}`)).toEqual(webhookReceipt);
	} finally {
		propagator?.dispose();
		database.close();
	}
});

test("native checkpoint receipt conflicts surface instead of returning unmatched", async () => {
	const directory = await mkdtemp(join(tmpdir(), "native-receipt-conflict-"));
	cleanups.push(() => rm(directory, { recursive: true, force: true }));
	const database = await Store.open(join(directory, "gateway.db"));
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "native-conflict",
			trigger: {
				kind: "script",
				command: ["poll"],
				intervalMs: 60_000,
				coverageCheckpoints: [{ source: "batch", from: "2030-12-01T00:00:00.000Z", to: "2030-12-01T01:00:00.000Z" }],
			},
			eventTypes: ["changed"],
			continuousCoverage: true,
			enabled: false,
		});
		registry.update({ monitorId: monitor.monitorId, enabled: true });
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "event-session" }),
				respond: async () => "[SILENT]",
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const key = createHash("sha256")
			.update(JSON.stringify(["script", "batch"]))
			.digest("hex");
		propagator.submit(
			monitor.monitorId,
			"changed",
			{
				stdout: "different",
				coverage: { from: "2030-12-01T01:00:00.000Z", to: "2030-12-01T02:00:00.000Z" },
			},
			`native:${key}`,
			"native",
		);
		const current = registry.get(monitor.monitorId);
		if (!current) throw new Error("expected monitor");
		expect(() => submitCheckpoint(registry, propagator as MonitorPropagator, current, "batch")).toThrow(
			"idempotency key already admitted",
		);
	} finally {
		propagator?.dispose();
		database.close();
	}
});

test("native checkpoint receipts keep source identity stable across eventTypes updates", async () => {
	const directory = await mkdtemp(join(tmpdir(), "native-receipt-eventtype-"));
	cleanups.push(() => rm(directory, { recursive: true, force: true }));
	const database = await Store.open(join(directory, "gateway.db"));
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "native-event-type-update",
			trigger: {
				kind: "script",
				command: ["poll"],
				intervalMs: 60_000,
				coverageCheckpoints: [{ source: "batch", from: "2030-12-01T00:00:00.000Z", to: "2030-12-01T01:00:00.000Z" }],
			},
			eventTypes: ["first"],
			continuousCoverage: true,
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "event-session" }),
				respond: async () => "[SILENT]",
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const firstId = submitCheckpoint(registry, propagator, monitor, "batch");
		expect(firstId).toBeTruthy();
		const updated = registry.update({ monitorId: monitor.monitorId, eventTypes: ["second"] });
		if (!updated) throw new Error("expected updated monitor");
		const secondId = submitCheckpoint(registry, propagator, updated, "batch");
		expect(secondId).toBe(firstId);
		expect(submitCheckpoint(registry, propagator, updated, "batch")).toBe(firstId);
		expect(database.monitors.eventRows()).toHaveLength(1);
		expect(database.monitors.coverage(monitor.monitorId).pending).toHaveLength(1);
	} finally {
		propagator?.dispose();
		database.close();
	}
});
