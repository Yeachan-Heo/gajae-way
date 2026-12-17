/**
 * End-to-end test suite for engagement.callback and monitor event delivery.
 *
 * Tests that inbound button presses (callback_query from Telegram) are:
 * 1. Admitted as monitor events
 * 2. Delivered to subscribed monitors with proper filtering
 * 3. Never start a chat turn
 */
import { afterEach, expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromScript } from "./session-port.fake";

const ORIGIN = { platform: "telegram", kind: "dm", conversationId: "123", peerId: "456" } as const;
const target = { origin: ORIGIN, callbackMessageId: "123:999" };

let directory = "";
let server: GatewayServer | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

interface Client {
	send(value: unknown): Promise<void>;
	sendBatch(values: readonly unknown[]): Promise<void>;
	frames: any[];
	readonly partial: number;
	readonly badLines: number;
	close(): void;
}

async function connect(socketPath: string): Promise<Client> {
	const frames: any[] = [];
	let buffered = "";
	let badLines = 0;
	const utf8 = new TextDecoder("utf-8");
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += utf8.decode(data, { stream: true });
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) {
					if (!line) continue;
					try {
						frames.push(JSON.parse(line));
					} catch {
						badLines += 1;
					}
				}
			},
		},
	});

	return {
		frames,
		badLines,
		get partial() {
			return buffered.length;
		},
		send: async (value: unknown) => {
			const json = JSON.stringify(value);
			const buffer = new TextEncoder().encode(json + "\n");
			let wrote = 0;
			while (wrote < buffer.length) wrote += socket.write(buffer.slice(wrote)) ?? 0;
		},
		sendBatch: async (values: readonly unknown[]) => {
			let batch = "";
			for (const value of values) batch += JSON.stringify(value) + "\n";
			const buffer = new TextEncoder().encode(batch);
			let wrote = 0;
			while (wrote < buffer.length) wrote += socket.write(buffer.slice(wrote)) ?? 0;
		},
		close: () => socket.close(),
	};
}

async function gateway(): Promise<{ client: Client; database: Store }> {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-callbacks-e2e-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: {
			"123": { engagement: "open" },
		},
		ownerTarget: { origin: ORIGIN },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => ({ sessionId: `session-${originKey}-${epoch}` }),
		respond: async () => "[SILENT]",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	await client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 60 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	return { client, database };
}

function response(frames: any[], id: string): any {
	return frames.find((frame) => frame.type === "response" && frame.id === id);
}

function monitorEvents(frames: any[]): any[] {
	return frames.filter((frame) => frame.type === "event" && frame.event === "monitor.event");
}

test("engagement.callback records context and responds to adapter", async () => {
	const { client } = await gateway();
	await client.send({
		v: "0.1",
		type: "request",
		id: "cb1",
		verb: "engagement.callback",
		params: {
			origin: ORIGIN,
			targetMessageId: "123:999",
			data: "approve:light",
			engagement: { authorId: "456", authorName: "user" },
		},
	});

	await Bun.sleep(100);
	const resp = response(client.frames, "cb1");
	expect(resp).toBeDefined();
	expect(resp.result).toEqual({ recorded: true, engaged: false });
});

test("engagement.callback emits monitor events for monitors that subscribe to callbacks", async () => {
	const { client, database } = await gateway();

	// Create a monitor that subscribes to callback events
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "test-callback-monitor",
		channelTarget: target,
		trigger: { kind: "webhook", route: "test-route" }, // Webhook trigger for testing
		eventTypes: ["callback"], // This monitor is interested in callback events
		instruction: "Handle callback events",
	});
	expect(monitor.monitorId).toBeDefined();

	await client.send({
		v: "0.1",
		type: "request",
		id: "cb1",
		verb: "engagement.callback",
		params: {
			origin: ORIGIN,
			targetMessageId: "123:999",
			data: "approve:light",
			engagement: { authorId: "456", authorName: "user" },
		},
	});

	await Bun.sleep(200);

	// Check that a monitor event was emitted
	const events = monitorEvents(client.frames);
	expect(events.length).toBeGreaterThan(0);

	// Find the callback event for our monitor
	const callbackEvent = events.find(
		(e) => e.payload.monitorId === monitor.monitorId && e.payload.eventType === "callback",
	);
	expect(callbackEvent).toBeDefined();
	expect(callbackEvent.payload.stage).toBe("admitted");
});

test("engagement.callback does not emit events to monitors that don't subscribe to callbacks", async () => {
	const { client, database } = await gateway();

	// Create a monitor that does NOT subscribe to callback events
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "test-non-callback-monitor",
		channelTarget: target,
		trigger: { kind: "webhook", route: "test-route" },
		eventTypes: ["deploy"], // Different event type
		instruction: "Handle deploys",
	});

	const eventsBefore = monitorEvents(client.frames).length;

	await client.send({
		v: "0.1",
		type: "request",
		id: "cb1",
		verb: "engagement.callback",
		params: {
			origin: ORIGIN,
			targetMessageId: "123:999",
			data: "approve:light",
			engagement: { authorId: "456", authorName: "user" },
		},
	});

	await Bun.sleep(200);

	// Should not have any new monitor events for this monitor
	const newEvents = monitorEvents(client.frames).slice(eventsBefore);
	const callbackEvents = newEvents.filter(
		(e) => e.payload.monitorId === monitor.monitorId && e.payload.eventType === "callback",
	);
	expect(callbackEvents).toHaveLength(0);
});

test("engagement.callback isolates same-chat monitors by message", async () => {
	const { client, database } = await gateway();

	// Create multiple monitors with different subscriptions
	const registry = new MonitorRegistry(database);
	const monitor1 = registry.add({
		name: "callback-monitor-1",
		channelTarget: target,
		trigger: { kind: "webhook", route: "route-1" },
		eventTypes: ["callback"],
		instruction: "Handle callbacks",
	});
	const monitor2 = registry.add({
		name: "callback-monitor-2",
		channelTarget: { ...target, callbackMessageId: "123:998" },
		trigger: { kind: "webhook", route: "route-2" },
		eventTypes: ["callback"],
		instruction: "Also handles callbacks",
	});
	const monitor3 = registry.add({
		name: "other-monitor",
		trigger: { kind: "webhook", route: "route-3" },
		eventTypes: ["deploy"],
		instruction: "Only handles deploys",
	});

	await client.send({
		v: "0.1",
		type: "request",
		id: "cb1",
		verb: "engagement.callback",
		params: {
			origin: ORIGIN,
			targetMessageId: "123:999",
			data: "approve:light",
			engagement: { authorId: "456", authorName: "user" },
		},
	});

	await Bun.sleep(200);

	const events = monitorEvents(client.frames);
	const callbackEvents = events.filter((e) => e.payload.eventType === "callback");

	// Only monitor1 owns the message.
	const monitor1Events = callbackEvents.filter((e) => e.payload.monitorId === monitor1.monitorId);
	const monitor2Events = callbackEvents.filter((e) => e.payload.monitorId === monitor2.monitorId);
	const monitor3Events = callbackEvents.filter((e) => e.payload.monitorId === monitor3.monitorId);

	expect(monitor1Events.length).toBeGreaterThan(0);
	expect(monitor2Events).toHaveLength(0);
	expect(monitor3Events).toHaveLength(0);
});

test("callback event payload includes data, messageId, origin, and author", async () => {
	const { client, database } = await gateway();

	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "callback-monitor",
		channelTarget: target,
		trigger: { kind: "webhook", route: "test-route" },
		eventTypes: ["callback"],
		instruction: "Handle callbacks",
	});

	await client.send({
		v: "0.1",
		type: "request",
		id: "cb1",
		verb: "engagement.callback",
		params: {
			origin: ORIGIN,
			targetMessageId: "123:999",
			data: "approve:light",
			engagement: { authorId: "456", authorName: "alice" },
		},
	});

	await Bun.sleep(200);

	const events = monitorEvents(client.frames);
	const callbackEvent = events.find(
		(e) => e.payload.monitorId === monitor.monitorId && e.payload.eventType === "callback",
	);

	expect(callbackEvent).toBeDefined();
	const row = database.monitors.eventGet(callbackEvent.payload.eventId);
	if (!row) throw new Error("missing persisted callback");
	expect(JSON.parse(row.payload_json)).toEqual({
		origin: ORIGIN,
		messageId: "123:999",
		data: "approve:light",
		author: { authorId: "456", authorName: "alice" },
	});
	expect(callbackEvent.payload.eventType).toBe("callback");
});

async function press(client: Client, authorId = "456", sourceEventId: string = crypto.randomUUID()) {
	const id = `press-${crypto.randomUUID()}`;
	await client.send({
		v: "0.1",
		type: "request",
		id,
		verb: "engagement.callback",
		params: { origin: ORIGIN, targetMessageId: "123:999", data: "approve", sourceEventId, engagement: { authorId } },
	});
	for (let i = 0; i < 200; i++) {
		const reply = client.frames.find((frame) => frame.id === id);
		if (reply) return reply;
		await Bun.sleep(5);
	}
	throw new Error("missing callback reply");
}

const spec = {
	name: "bound",
	trigger: { kind: "webhook", route: "bound" } as const,
	eventTypes: ["callback"],
	channelTarget: target,
};

test("a different chat and an unbound subscription receive nothing", async () => {
	const { client, database } = await gateway();
	const registry = new MonitorRegistry(database);
	registry.add({
		...spec,
		channelTarget: { origin: { ...ORIGIN, conversationId: "321" }, callbackMessageId: "321:999" },
	});
	registry.add({ ...spec, name: "unbound", trigger: { kind: "webhook", route: "other" }, channelTarget: null });
	registry.add({
		...spec,
		name: "other-topic",
		channelTarget: {
			...target,
			origin: { platform: "telegram", kind: "topic", parentId: "123", conversationId: "123.42" },
		},
	});
	expect((await press(client)).result.recorded).toBe(true);
	expect(monitorEvents(client.frames)).toHaveLength(0);
});

test("ambiguous ownership never fans out", async () => {
	const { client, database } = await gateway();
	const registry = new MonitorRegistry(database);
	registry.add(spec);
	registry.add({ ...spec, name: "duplicate", trigger: { kind: "webhook", route: "other" } });
	expect((await press(client)).error?.code).toBe("invalid_params");
	expect(monitorEvents(client.frames)).toHaveLength(0);
});

test("open engagement does not authorize another presser", async () => {
	const { client, database } = await gateway();
	new MonitorRegistry(database).add(spec);
	expect((await press(client, "789")).error?.code).toBe("unauthorized");
	expect(monitorEvents(client.frames)).toHaveLength(0);
});

test("admission failure reaches the adapter instead of recorded success", async () => {
	const { client, database } = await gateway();
	new MonitorRegistry(database).add(spec);
	const failure = spyOn(database.monitors, "eventCreate").mockImplementation(() => {
		throw new Error("admission failed");
	});
	try {
		expect((await press(client)).error?.code).toBe("verb_failed");
		expect(monitorEvents(client.frames)).toHaveLength(0);
	} finally {
		failure.mockRestore();
	}
});

test("a retried callback source event is admitted once and returns the prior result", async () => {
	const { client, database } = await gateway();
	const monitor = new MonitorRegistry(database).add(spec);
	const first = await press(client, "456", "telegram-update-5");
	const second = await press(client, "456", "telegram-update-5");
	expect(first.result).toEqual({ recorded: true, engaged: false });
	expect(second.result).toEqual(first.result);
	await Bun.sleep(200);
	const callbackEvents = monitorEvents(client.frames).filter(
		(e) => e.payload.monitorId === monitor.monitorId && e.payload.eventType === "callback",
	);
	expect(callbackEvents).toHaveLength(1);
	expect(database.monitors.eventRows()).toHaveLength(1);
});

test("failed callback admission rolls back the source receipt for a safe retry", async () => {
	const { client, database } = await gateway();
	const monitor = new MonitorRegistry(database).add(spec);
	const original = database.monitors.eventCreate.bind(database.monitors);
	let failNext = true;
	const failure = spyOn(database.monitors, "eventCreate").mockImplementation((tx, row) => {
		if (failNext) {
			failNext = false;
			throw new Error("admission failed");
		}
		return original(tx, row);
	});
	try {
		expect((await press(client, "456", "telegram-update-6")).error?.code).toBe("verb_failed");
		expect(monitorEvents(client.frames)).toHaveLength(0);
		expect((await press(client, "456", "telegram-update-6")).result).toEqual({ recorded: true, engaged: false });
		await Bun.sleep(200);
		const callbackEvents = monitorEvents(client.frames).filter(
			(e) => e.payload.monitorId === monitor.monitorId && e.payload.eventType === "callback",
		);
		expect(callbackEvents).toHaveLength(1);
		expect(database.monitors.eventRows()).toHaveLength(1);
	} finally {
		failure.mockRestore();
	}
});
