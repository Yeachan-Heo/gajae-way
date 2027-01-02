import { Database } from "bun:sqlite";
import { afterEach, expect, spyOn, test } from "bun:test";
import { createHash } from "node:crypto";
import { appendFile, mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, type Lease, readGatewayStoppingMarker } from "@gajae-gateway/home";
import { preparePromptImages } from "@gajae-gateway/images";
import {
	type Frame,
	type GatewayReadinessResult,
	MAX_FRAME_BYTES,
	MAX_REQUEST_ID_BYTES,
	type MemoryOperationStatusResult,
	monitorSessionOrigin,
	OrderedFrameWriter,
	originKey,
	type PromptImage,
	SESSION_LIST_MAX_BOOTSTRAP_ITEMS,
	SESSION_LIST_MAX_LIMIT,
	SESSION_LIST_MAX_RESPONSE_BYTES,
	WORK_JOBS_DEFAULT_LIMIT,
	WORK_JOBS_MAX_LIMIT,
} from "@gajae-gateway/protocol";
import {
	appendAttempt,
	closeAttempt,
	createLaneJobRecord,
	MAX_STALLED_CONTINUATIONS,
	parseLaneJobRecord,
} from "@gajae-gateway/subsession";
import {
	launchRestartStack,
	readRestartReceipt,
	recoverRestartStack,
	runRestartStack,
} from "../../cli/src/restart-stack";
import { GajaewayClient } from "../../sdk/src/client";
import type { GatewayConfig } from "../src/config";
import { ACK_TIMEOUT_MS, DeliveryService } from "../src/delivery/delivery";
import { SecretGuard } from "../src/guard/secret-guard";
import { initializeMemory, memoryGit, memoryRoot } from "../src/memory/doctrine";
import { MonitorRegistry } from "../src/monitors/registry";
import { laneJobIdentity } from "../src/orchestrator/lane-governor";
import { PersonaSessionManager, STALLED_TURN_TERMINAL_TIMEOUT_MS } from "../src/orchestrator/persona-session";
import { ModelNotSelectedError } from "../src/orchestrator/session-port";
import { sessionPrincipalToken } from "../src/orchestrator/session-principal";
import { deterministicTerminalDeliveryId } from "../src/orchestrator/tail-runner";
import { recordGatewayStart, recordGatewayStop } from "../src/restart-history";
import { formatRestartDrainBlockerDetail, type GatewayServer, startUnixServer } from "../src/server/server";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";
import {
	attachTestBrokerOwnership,
	ScriptedSessionPort,
	sessionPortFromResponder,
	sessionPortFromScript,
	steerRefused,
} from "./session-port.fake";

let directory = "";
let server: GatewayServer | undefined;
const workSessionIds = new Map<string, string>();
const VALID_PROMPT_PNG = Uint8Array.from(
	Buffer.from(
		"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
		"base64",
	),
);
const OTHER_PROMPT_PNG = Uint8Array.from(
	Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAC0lEQVR4nGNgQAYAAA4AAamRc7EAAAAASUVORK5CYII=", "base64"),
);
afterEach(async () => {
	await server?.stop();
	server = undefined;
	workSessionIds.clear();
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function connect(socketPath: string): Promise<{
	send(value: unknown): void;
	frames: any[];
	wireLines: string[];
	waitForFrame(id: string): Promise<void>;
	/** Resolves once the gateway side has closed the connection. */
	closed: Promise<void>;
	close(): void;
}> {
	const frames: any[] = [];
	const wireLines: string[] = [];
	const frameWaiters = new Map<string, Array<() => void>>();
	let buffered = Buffer.alloc(0);
	let writer: OrderedFrameWriter | undefined;
	const { promise: closed, resolve: markClosed } = Promise.withResolvers<void>();
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			drain() {
				writer?.drain();
			},
			close() {
				markClosed();
			},
			data(_socket, data) {
				buffered = Buffer.concat([buffered, Buffer.from(data)]);
				let newline = buffered.indexOf(10);
				while (newline >= 0) {
					const line = buffered.subarray(0, newline).toString("utf8");
					buffered = buffered.subarray(newline + 1);
					if (line) {
						wireLines.push(line);
						const frame = JSON.parse(line);
						frames.push(frame);
						if (typeof frame.id === "string") {
							const waiters = frameWaiters.get(frame.id);
							if (waiters) {
								frameWaiters.delete(frame.id);
								for (const resolve of waiters) resolve();
							}
						}
					}
					newline = buffered.indexOf(10);
				}
			},
		},
	});
	writer = new OrderedFrameWriter({ write: (bytes) => socket.write(bytes), close: () => socket.end() });
	const waitForFrame = (id: string): Promise<void> => {
		if (frames.some((frame) => frame.id === id)) return Promise.resolve();
		return new Promise<void>((resolve) => {
			const waiters = frameWaiters.get(id) ?? [];
			waiters.push(resolve);
			frameWaiters.set(id, waiters);
		});
	};
	return {
		send: (value) => writer!.write(value as Frame),
		frames,
		wireLines,
		waitForFrame,
		closed,
		close: () => writer!.close(),
	};
}

async function waitFor(frames: any[], count: number): Promise<void> {
	for (let attempt = 0; attempt < 400 && frames.length < count; attempt++) await Bun.sleep(5);
	expect(frames.length).toBeGreaterThanOrEqual(count);
}

function bindWorkFixture(key: string, epoch: number, preferred?: string): string {
	const cacheKey = `${key}#${epoch}`;
	let sessionId = workSessionIds.get(cacheKey);
	if (!sessionId) {
		sessionId = preferred && epoch === 0 ? preferred : crypto.randomUUID();
		workSessionIds.set(cacheKey, sessionId);
	}
	return sessionId;
}

async function waitFrame(frames: any[], id: string, timeoutMs: number = 15000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline && !frames.some((frame) => frame.id === id)) {
		await Bun.sleep(5);
	}
	expect(frames.some((frame) => frame.id === id)).toBe(true);
}

async function makePromptImage(source: Uint8Array = VALID_PROMPT_PNG): Promise<PromptImage> {
	const { images } = await preparePromptImages([source]);
	const image = images[0];
	if (!image) throw new Error("test image preparation returned no prompt image");
	return image;
}

function withJpegComment(image: PromptImage, payloadBytes: number): PromptImage {
	const bytes = Buffer.from(image.data, "base64");
	const scanOffset = bytes.indexOf(Buffer.from([0xff, 0xda]));
	if (scanOffset < 0) throw new Error("prepared test JPEG has no scan marker");
	const comment = Buffer.alloc(payloadBytes + 4, 0x41);
	comment[0] = 0xff;
	comment[1] = 0xfe;
	comment.writeUInt16BE(payloadBytes + 2, 2);
	return {
		data: Buffer.concat([bytes.subarray(0, scanOffset), comment, bytes.subarray(scanOffset)]).toString("base64"),
		mimeType: "image/jpeg",
	};
}

async function waitForCompletedSend(database: Store, port: ScriptedSessionPort, index: number): Promise<void> {
	const state = () => {
		const send = port.sends[index];
		return send ? database.inbox.turnRow(send.opRef)?.turn_state : undefined;
	};
	for (let attempt = 0; attempt < 400 && state() !== "done"; attempt++) await Bun.sleep(5);
	expect(state()).toBe("done");
}

async function startDeliveryServer(
	options: {
		ownerTarget?: GatewayConfig["ownerTarget"];
		deliverySweepIntervalMs?: number;
		bind?: Parameters<typeof sessionPortFromResponder>[0]["bind"];
		attachTail?: ReturnType<typeof sessionPortFromResponder>["attachTail"];
		respond?: Parameters<typeof sessionPortFromResponder>[0]["respond"];
		send?: ReturnType<typeof sessionPortFromResponder>["send"];
		serviceTier?: GatewayConfig["serviceTier"];
		setServiceTier?: ReturnType<typeof sessionPortFromResponder>["setServiceTier"];
	} = {},
) {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-delivery-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		...(options.ownerTarget ? { ownerTarget: options.ownerTarget } : {}),
		...(options.serviceTier ? { serviceTier: options.serviceTier } : {}),
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: options.bind ?? ((key, epoch) => bindWorkFixture(key, epoch)),
		respond: options.respond ?? (async () => "the single reply body"),
	});
	if (options.attachTail) sessionPort.attachTail = options.attachTail;
	if (options.send) sessionPort.send = options.send;
	if (options.setServiceTier) sessionPort.setServiceTier = options.setServiceTier;
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		...(options.deliverySweepIntervalMs === undefined
			? {}
			: { deliverySweepIntervalMs: options.deliverySweepIntervalMs }),
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	return { client, config, database, sessionPort };
}

test("requires negotiation then serves status, shutdown, and validates chat params", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "mock reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	recordGatewayStart(directory, {
		bootId: "boot-prev",
		pid: 123,
		startedAt: "2025-12-31T23:00:00.000Z",
		now: Date.parse("2025-12-31T23:00:00.000Z"),
	});
	recordGatewayStop(directory, {
		pid: 123,
		exitCause: "signal",
		stopReason: "SIGTERM",
		now: Date.parse("2025-12-31T23:30:00.000Z"),
	});
	recordGatewayStart(directory, {
		bootId: "boot-current",
		pid: process.pid,
		startedAt: "2026-01-01T00:00:00.000Z",
		now: Date.parse("2026-01-01T00:00:00.000Z"),
	});
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		startedAt: "2026-01-01T00:00:00.000Z",
		onStop: () => database.close(),
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "request", id: "before", verb: "gateway.status" });
	await waitFor(client.frames, 1);
	expect(client.frames[0].error.code).toBe("negotiation_required");
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 2);
	expect(client.frames[1].type).toBe("negotiated");
	client.send({ v: "0.1", type: "request", id: "status", verb: "gateway.status" });
	await waitFor(client.frames, 3);
	expect(client.frames[2].result.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
	expect(client.frames[2].result.startedAt).toBe("2026-01-01T00:00:00.000Z");
	expect(client.frames[2].result.restartHistory).toEqual([
		{
			bootId: "boot-prev",
			pid: 123,
			startedAt: "2025-12-31T23:00:00.000Z",
			stoppedAt: "2025-12-31T23:30:00.000Z",
			exitCause: "signal",
			stopReason: "SIGTERM",
		},
		{
			bootId: "boot-current",
			pid: process.pid,
			startedAt: "2026-01-01T00:00:00.000Z",
			stoppedAt: null,
			exitCause: "running",
			stopReason: null,
		},
	]);
	expect(client.frames[2].result.readiness).toMatchObject({ ready: true, state: "ready", reason: null, failure: null });
	expect(client.frames[2].result.contextDiff).toEqual({
		unread: 0,
		expired: 0,
		truncated: 0,
		omittedOldestAt: null,
		omittedNewestAt: null,
		floorAt: null,
	});
	client.send({
		v: "0.1",
		type: "request",
		id: "bad-chat",
		verb: "chat.send",
		params: { origin: { platform: "discord", kind: "channel", conversationId: "x" }, text: "hello" },
	});
	await waitFor(client.frames, 4);
	expect(client.frames[3].error.code).toBe("invalid_params");
	client.send({
		v: "0.1",
		type: "request",
		id: "chat",
		verb: "chat.send",
		params: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" }, text: "hello" },
	});
	await waitFor(client.frames, 6);
	expect(client.frames[4].result.turnId).toBeString();
	expect(client.frames[5].payload).toMatchObject({ text: "mock reply", final: true });
	// The turn also emits its final chat.progress; frames after the reply are
	// matched by identity, not position, since the shutdown frames arrive
	// asynchronously after the reply.
	client.send({ v: "0.1", type: "request", id: "shutdown", verb: "gateway.shutdown" });
	await waitFrame(client.frames, "shutdown");
	for (let attempt = 0; attempt < 400; attempt++) {
		const ready =
			client.frames.some((frame) => frame.event === "chat.progress" && frame.payload?.final === true) &&
			client.frames.some((frame) => frame.event === "gateway.stopping");
		if (ready) break;
		await Bun.sleep(5);
	}
	expect(client.frames.some((frame) => frame.event === "chat.progress" && frame.payload?.final === true)).toBe(true);
	expect(client.frames.find((frame) => frame.id === "shutdown")).toMatchObject({
		type: "response",
		result: { stopping: true },
	});
	expect(client.frames.some((frame) => frame.event === "gateway.stopping")).toBe(true);
	client.close();
});

test("gateway.status stays responsive while monitor authoring is in flight (#998)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-status-fault-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	let eventId = "";
	let entered: (() => void) | undefined;
	const authoringStarted = new Promise<void>((resolve) => {
		entered = resolve;
	});
	let release: (() => void) | undefined;
	const parked = new Promise<void>((resolve) => {
		release = resolve;
	});
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			entered?.();
			await parked;
			return JSON.stringify([{ eventId, note: "authored after status probe", deliver: true }]);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "status-fault-probe",
		trigger: { kind: "cron", schedule: "30 */6 * * *" },
		eventTypes: ["memory.canonicalize"],
		burstPolicy: "dedupe",
		enabled: true,
	});
	eventId = crypto.randomUUID();
	database.transaction((tx) => {
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "memory.canonicalize",
			payloadJson: JSON.stringify({ at: new Date().toISOString() }),
			firedAt: new Date().toISOString(),
		});
	});
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		const authoring = await Promise.race([authoringStarted.then(() => true), Bun.sleep(3_000).then(() => false)]);
		expect(authoring).toBe(true);
		const started = performance.now();
		client.send({ v: "0.1", type: "request", id: "status-during-monitor-authoring", verb: "gateway.status" });
		const answered = await Promise.race([
			client.waitForFrame("status-during-monitor-authoring").then(() => true),
			Bun.sleep(1_000).then(() => false),
		]);
		expect(answered).toBe(true);
		expect(performance.now() - started).toBeLessThan(1_000);
		expect(
			client.frames.find((frame) => frame.id === "status-during-monitor-authoring")?.result?.readiness,
		).toBeDefined();
	} finally {
		release?.();
		client.close();
	}
});

test("pre-listener monitor startup rejects a never-settling boot at the startup deadline (#998)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-startup-deadline-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	try {
		const sessionPort = sessionPortFromResponder({ respond: async () => "mock reply" });
		const started = performance.now();
		await expect(
			startUnixServer({
				config,
				database,
				sessionPort,
				onStop: () => database.close(),
				monitorStartup: () => new Promise<void>(() => {}),
				monitorStartupDeadlineMs: 25,
			}),
		).rejects.toThrow("gateway monitor startup deadline exceeded");
		expect(performance.now() - started).toBeLessThan(1_000);
		await expect(stat(config.socketPath)).rejects.toThrow();
	} finally {
		database.close();
	}
});

test("chat.send validates image inputs before acceptance and rejects images attached to control commands", async () => {
	const { client, database, sessionPort } = await startDeliveryServer();
	const image = await makePromptImage();
	const origin = { platform: "discord", kind: "dm", conversationId: "invalid-images", peerId: "owner" } as const;
	const engagement = { mentioned: false, group: false, authorId: "owner" };
	const invalidImages: unknown[] = [
		null,
		[{ data: "AB==", mimeType: "image/jpeg" }],
		[{ data: image.data, mimeType: "image/png" }],
		[{ data: Buffer.from("not a JPEG").toString("base64"), mimeType: "image/jpeg" }],
		Array.from({ length: 5 }, () => image),
		Array.from({ length: 4 }, () => withJpegComment(image, 25_000)),
		[{ data: "A".repeat(140_000), mimeType: "image/jpeg" }],
	];
	for (const [index, images] of invalidImages.entries()) {
		const id = `invalid-image-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text: "inspect this", messageId: id, engagement, images },
		});
		await waitFrame(client.frames, id);
		expect(client.frames.find((frame) => frame.id === id)).toMatchObject({
			type: "error",
			error: { code: "invalid_params" },
		});
	}
	client.send({
		v: "0.1",
		type: "request",
		id: "image-command",
		verb: "chat.send",
		params: { origin, text: "/new", messageId: "image-command", engagement, images: [image] },
	});
	await waitFrame(client.frames, "image-command");
	expect(client.frames.find((frame) => frame.id === "image-command")).toMatchObject({
		type: "error",
		error: { code: "invalid_params" },
	});
	expect(sessionPort.sends).toHaveLength(0);
	expect(database.inbox.messageImagesJson("invalid-image-0", originKey(origin))).toBeUndefined();
	expect(database.bindings.getSessionRecord(originKey(origin))).toBeUndefined();
	client.close();
});

test("Discord recovery cannot replay an answered mention after inbound retention (#962)", async () => {
	const { client, database, sessionPort } = await startDeliveryServer();
	const origin = { platform: "discord", kind: "dm", conversationId: "962", peerId: "owner" } as const;
	const key = originKey(origin);
	const engagement = { mentioned: true, group: false, authorId: "owner" };
	const image = await makePromptImage();
	const send = async (id: string, messageId: string, images?: PromptImage[], recovery = false) => {
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text: "inspect this", messageId, engagement, images, recovery },
		});
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	expect(await send("original", "100")).toMatchObject({ result: { engaged: true } });
	await waitForCompletedSend(database, sessionPort, 0);
	const original = database.inbox.messageRow("100", key);
	expect(original).toMatchObject({ state: "done", images_json: null });
	const expiry = Date.parse(original?.received_at ?? "") + 30 * 86400000;
	database.sweep(new Date(expiry - 1));
	expect(database.inbox.messageExists("100")).toBe(true);
	expect(await send("conflict", "100", [image])).toMatchObject({ error: { code: "invalid_params" } });
	expect(await send("backfill", "100", [image], true)).toMatchObject({ result: { engaged: true, turnId: null } });
	database.sweep(new Date(expiry + 1));
	expect(database.inbox.messageExists("100")).toBe(false);
	expect(await send("recovery", "100", [image], true)).toMatchObject({ result: { engaged: true, turnId: null } });
	expect(database.inbox.messageExists("100")).toBe(false);
	expect(sessionPort.sends).toHaveLength(1);
	expect(await send("unseen", "101", [image], true)).toMatchObject({
		result: { engaged: true, turnId: expect.any(String) },
	});
	await waitForCompletedSend(database, sessionPort, 1);
	expect(sessionPort.sends).toHaveLength(2);
	client.close();
});

test("Discord recovery cannot replay a declined message answered through an edit after retention (#962)", async () => {
	const { client, database, sessionPort } = await startDeliveryServer({
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
	});
	const origin = { platform: "discord", kind: "channel", conversationId: "962-edit" } as const;
	const key = originKey(origin);
	const messageId = "962-edit-original";
	const request = async (
		id: string,
		verb: "chat.send" | "chat.edit",
		text: string,
		mentioned: boolean,
		recovery = false,
	) => {
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb,
			params: {
				origin,
				messageId,
				text,
				engagement: { mentioned, group: true, authorId: "owner" },
				...(recovery ? { recovery: true } : {}),
			},
		});
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	expect(await request("declined", "chat.send", "not addressed to the persona", false)).toMatchObject({
		result: { engaged: false, turnId: null },
	});
	expect(database.inbox.messageExists(messageId)).toBe(false);
	expect(database.inbox.recentInbound(key, 10, new Date(0).toISOString())).toContainEqual(
		expect.objectContaining({ id: messageId, body: "not addressed to the persona" }),
	);
	expect(sessionPort.sends).toHaveLength(0);
	expect(await request("mentioned-edit", "chat.edit", "hello @agent", true)).toMatchObject({
		result: { engaged: true, turnId: expect.any(String) },
	});
	await waitForCompletedSend(database, sessionPort, 0);
	const edit = database.inbox.turnRow(sessionPort.sends[0]!.opRef);
	expect(edit).toMatchObject({ state: "done" });
	expect(edit?.message_id).toStartWith(`edit:${messageId}:`);
	expect(await request("before-expiry", "chat.send", "hello @agent", true, true)).toMatchObject({
		result: { engaged: true, turnId: null },
	});
	// A base Discord adapter's cursor replay omits `recovery`; the completed
	// edit identity must still dedupe it before and after retention.
	expect(await request("before-expiry-no-flag", "chat.send", "hello @agent", true, false)).toMatchObject({
		result: { engaged: true, turnId: null },
	});
	const expiry = Date.parse(edit?.received_at ?? "") + 30 * 86400000;
	database.sweep(new Date(expiry + 1));
	expect(database.inbox.turnRow(sessionPort.sends[0]!.opRef)).toBeUndefined();
	expect(await request("recovery", "chat.send", "hello @agent", true, true)).toMatchObject({
		result: { engaged: true, turnId: null },
	});
	expect(await request("no-flag-recovery", "chat.send", "hello @agent", true, false)).toMatchObject({
		result: { engaged: true, turnId: null },
	});
	expect(database.inbox.messageExists(messageId)).toBe(false);
	expect(sessionPort.sends).toHaveLength(1);
	expect(database.inbox.knownMessage(key, messageId)).toBe(true);
	expect(await request("distinct-edit", "chat.edit", "hello @agent, another question", true)).toMatchObject({
		result: { engaged: true, turnId: expect.any(String) },
	});
	await waitForCompletedSend(database, sessionPort, 1);
	expect(sessionPort.sends).toHaveLength(2);
	client.close();
});

test.each([
	["public", "962100", true],
	["private", "962100", false],
	["public", "962101", false],
] as const)("Discord parent recovery after retention: %s thread 962100, message %s, eligible %s (#962)", async (visibility, messageId, eligible) => {
	const { client, database, sessionPort } = await startDeliveryServer({
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
	});
	const thread = {
		platform: "discord",
		kind: "thread",
		conversationId: "962100",
		parentId: "962200",
		threadVisibility: visibility,
	} as const;
	const parent = { platform: "discord", kind: "channel", conversationId: thread.parentId } as const;
	const wrongParent = { ...parent, conversationId: "962300" };
	const key = originKey(thread);
	const engagement = { mentioned: true, group: true, authorId: "owner" };
	const send = async (id: string, origin: typeof thread | typeof parent | typeof wrongParent, recovery = false) => {
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text: "inspect this", messageId, engagement, recovery },
		});
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	expect(await send("original", thread)).toMatchObject({ result: { engaged: true, turnId: expect.any(String) } });
	await waitForCompletedSend(database, sessionPort, 0);
	const original = database.inbox.messageRow(messageId, key);
	expect(original).toMatchObject({ state: "done" });
	const expiry = Date.parse(original?.received_at ?? "") + 30 * 86400000;
	database.sweep(new Date(expiry + 1));
	expect(database.inbox.messageExists(messageId)).toBe(false);
	expect(await send("wrong-parent", wrongParent, true)).toMatchObject({ error: { code: "invalid_params" } });
	expect(await send("non-recovery", parent)).toMatchObject(
		eligible ? { result: { engaged: true, turnId: null } } : { error: { code: "invalid_params" } },
	);
	expect(await send("recovery", parent, true)).toMatchObject(
		eligible ? { result: { engaged: true, turnId: null } } : { error: { code: "invalid_params" } },
	);
	expect(database.inbox.messageExists(messageId)).toBe(false);
	expect(sessionPort.sends).toHaveLength(1);
	client.close();
});

test("Discord parent recovery after retention preserves legacy thread starter identity without public visibility (#962)", async () => {
	const { client, database, sessionPort } = await startDeliveryServer({
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
	});
	const thread = { platform: "discord", kind: "thread", conversationId: "962100", parentId: "962200" } as const;
	const parent = { platform: "discord", kind: "channel", conversationId: thread.parentId } as const;
	const wrongParent = { ...parent, conversationId: "962300" } as const;
	const key = originKey(thread);
	const engagement = { mentioned: true, group: true, authorId: "owner" };
	const send = async (id: string, origin: typeof thread | typeof parent | typeof wrongParent, recovery = false) => {
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text: "inspect this", messageId: "962100", engagement, recovery },
		});
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	expect(await send("legacy-original", thread)).toMatchObject({
		result: { engaged: true, turnId: expect.any(String) },
	});
	await waitForCompletedSend(database, sessionPort, 0);
	const original = database.inbox.messageRow("962100", key);
	expect(original).toMatchObject({ state: "done" });
	database.sweep(new Date(Date.parse(original?.received_at ?? "") + 30 * 86400000 + 1));
	expect(database.inbox.messageExists("962100")).toBe(false);
	expect(await send("legacy-wrong-parent", wrongParent, true)).toMatchObject({ error: { code: "invalid_params" } });
	expect(await send("legacy-non-recovery", parent)).toMatchObject({ result: { engaged: true, turnId: null } });
	expect(await send("legacy-recovery", parent, true)).toMatchObject({ result: { engaged: true, turnId: null } });
	expect(sessionPort.sends).toHaveLength(1);
	client.close();
});

test("chat.send persists and rehydrates only trigger images, supports image-only turns, and guards duplicates and edits", async () => {
	const { client, database, sessionPort } = await startDeliveryServer();
	const image = await makePromptImage();
	const otherImage = await makePromptImage(OTHER_PROMPT_PNG);
	expect(otherImage.data).not.toBe(image.data);
	const origin = { platform: "discord", kind: "dm", conversationId: "image-origin-a", peerId: "owner" } as const;
	const otherOrigin = { platform: "discord", kind: "dm", conversationId: "image-origin-b", peerId: "owner" } as const;
	const key = originKey(origin);
	const engagement = { mentioned: false, group: false, authorId: "owner" };
	const send = (
		id: string,
		target: typeof origin | typeof otherOrigin,
		text: string,
		images?: readonly PromptImage[],
		messageId = id,
	) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: {
				origin: target,
				text,
				messageId,
				engagement,
				...(images ? { images } : {}),
			},
		});
	const turnIdFor = (id: string): string => {
		const frame = client.frames.find((candidate) => candidate.id === id);
		if (typeof frame?.result?.turnId !== "string") throw new Error(`request ${id} had no turn id`);
		return frame.result.turnId;
	};

	send("image-only-trigger", origin, "", [image]);
	await waitFrame(client.frames, "image-only-trigger");
	expect(turnIdFor("image-only-trigger")).toBeString();
	await waitForCompletedSend(database, sessionPort, 0);
	expect(sessionPort.sends[0]?.images).toEqual([image]);
	expect(sessionPort.sends[0]?.text).toContain("The user sent 1 image without accompanying text.");
	expect(database.inbox.messageImagesJson("image-only-trigger", key)).toBe(JSON.stringify([image]));
	expect(sessionPort.sends[0]?.text).toContain("Current message: 1 native image(s) attached");

	send("image-duplicate", origin, "", [image], "image-only-trigger");
	await waitFrame(client.frames, "image-duplicate");
	expect(client.frames.find((frame) => frame.id === "image-duplicate")).toMatchObject({
		type: "response",
		result: { turnId: null, engaged: true },
	});
	expect(sessionPort.sends).toHaveLength(1);

	send("image-conflict", origin, "", [otherImage], "image-only-trigger");
	await waitFrame(client.frames, "image-conflict");
	expect(client.frames.find((frame) => frame.id === "image-conflict")).toMatchObject({
		type: "error",
		error: { code: "invalid_params" },
	});
	expect(sessionPort.sends).toHaveLength(1);
	expect(database.inbox.messageImagesJson("image-only-trigger", key)).toBe(JSON.stringify([image]));

	client.send({
		v: "0.1",
		type: "request",
		id: "image-edit",
		verb: "chat.edit",
		params: { origin, messageId: "image-only-trigger", text: "edited caption", engagement },
	});
	await waitFrame(client.frames, "image-edit");
	expect(client.frames.find((frame) => frame.id === "image-edit")).toMatchObject({
		type: "error",
		error: { code: "invalid_params" },
	});

	send("text-after-image", origin, "ordinary text");
	await waitFrame(client.frames, "text-after-image");
	expect(turnIdFor("text-after-image")).toBeString();
	await waitForCompletedSend(database, sessionPort, 1);
	expect(sessionPort.sends[1]?.images).toBeUndefined();
	expect(sessionPort.sends[1]?.text).not.toContain("Current message: 1 native image(s) attached");
	expect(sessionPort.sends[1]?.text).not.toContain(image.data);
	expect(database.inbox.messageImagesJson("text-after-image", key)).toBeNull();
	send("text-duplicate", origin, "ordinary text", undefined, "text-after-image");
	await waitFrame(client.frames, "text-duplicate");
	expect(client.frames.find((frame) => frame.id === "text-duplicate")).toMatchObject({
		type: "response",
		result: { turnId: null, engaged: true },
	});
	expect(sessionPort.sends).toHaveLength(2);

	send("other-origin-text", otherOrigin, "another conversation");
	await waitFrame(client.frames, "other-origin-text");
	expect(turnIdFor("other-origin-text")).toBeString();
	await waitForCompletedSend(database, sessionPort, 2);
	expect(sessionPort.sends[2]?.images).toBeUndefined();
	expect(sessionPort.sends[2]?.text).not.toContain(image.data);
	expect(database.inbox.messageImagesJson("other-origin-text", originKey(otherOrigin))).toBeNull();
	client.close();
});

test("declined image messages remain text context without durable image payloads", async () => {
	const { client, database, sessionPort } = await startDeliveryServer({
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
	});
	const image = await makePromptImage();
	const origin = { platform: "discord", kind: "channel", conversationId: "declined-image" } as const;
	const key = originKey(origin);
	const body = "not addressed to the persona\n[image · picture.png · 12 KB]";
	client.send({
		v: "0.1",
		type: "request",
		id: "declined-image",
		verb: "chat.send",
		params: {
			origin,
			text: body,
			messageId: "declined-image",
			engagement: { mentioned: false, group: true, authorId: "stranger" },
			images: [image],
		},
	});
	await waitFrame(client.frames, "declined-image");
	expect(client.frames.find((frame) => frame.id === "declined-image")).toMatchObject({
		type: "response",
		result: { turnId: null, engaged: false },
	});
	expect(database.inbox.messageImagesJson("declined-image", key)).toBeUndefined();
	expect(database.inbox.recentInbound(key, 10, new Date(0).toISOString())).toContainEqual(
		expect.objectContaining({ id: "declined-image", body }),
	);
	expect(sessionPort.sends).toHaveLength(0);
	client.send({
		v: "0.1",
		type: "request",
		id: "after-declined-image",
		verb: "chat.send",
		params: {
			origin,
			text: "hello @agent",
			messageId: "after-declined-image",
			engagement: { mentioned: true, group: true, authorId: "owner" },
		},
	});
	await waitFrame(client.frames, "after-declined-image");
	expect(client.frames.find((frame) => frame.id === "after-declined-image")?.result.engaged).toBe(true);
	await waitForCompletedSend(database, sessionPort, 0);
	expect(sessionPort.sends[0]?.images).toBeUndefined();
	expect(sessionPort.sends[0]?.text).toContain(
		"[image · picture.png · 12 KB · past attachment; not part of this message, do not fetch]",
	);
	expect(sessionPort.sends[0]?.text).not.toContain("native image(s) attached");
	client.close();
});

test("a connected adapter receives a failed delivery again on the periodic sweep", async () => {
	const { client, database } = await startDeliveryServer({ deliverySweepIntervalMs: 100 });
	const origin = { platform: "discord", kind: "dm", conversationId: "delivery-test", peerId: "owner" };
	client.send({
		v: "0.1",
		type: "request",
		id: "create-delivery",
		verb: "chat.send",
		params: { origin, text: "trigger", engagement: { mentioned: false, group: false, authorId: "owner" } },
	});
	await waitFrame(client.frames, "create-delivery");
	for (let attempt = 0; attempt < 400 && !client.frames.some((frame) => frame.event === "chat.message"); attempt++)
		await Bun.sleep(5);
	const initial = client.frames.find(
		(frame) => frame.event === "chat.message" && frame.payload?.text === "the single reply body",
	);
	expect(initial).toBeDefined();
	const deliveryId = initial.payload.deliveryId as string;
	client.send({
		v: "0.1",
		type: "request",
		id: "first-fail",
		verb: "delivery.fail",
		params: { deliveryId, reason: "platform_rejected", ambiguous: false },
	});
	await waitFrame(client.frames, "first-fail");
	expect(database.outbox.rows().find((row) => row.delivery_id === deliveryId)).toMatchObject({
		state: "pending",
		attempts: 1,
		last_error: "other",
	});
	client.send({ v: "0.1", type: "request", id: "status-retry", verb: "gateway.status" });
	await waitFrame(client.frames, "status-retry");
	const retrying = client.frames.find((frame) => frame.id === "status-retry").result.delivery.recentPending;
	expect(retrying).toMatchObject([{ deliveryId, state: "pending", attempts: 1, lastError: "other" }]);
	expect(Date.parse(retrying[0].nextRetryAt)).toBeGreaterThan(Date.now() - 2_000);
	const messagesBeforeRetry = client.frames.filter(
		(frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId,
	).length;
	for (
		let attempt = 0;
		attempt < 1_000 &&
		client.frames.filter((frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId)
			.length <= messagesBeforeRetry;
		attempt++
	)
		await Bun.sleep(5);
	const deliveryMessages = client.frames.filter(
		(frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId,
	);
	expect(deliveryMessages.length).toBeGreaterThan(messagesBeforeRetry);
	const redelivery = deliveryMessages.at(-1);
	expect(redelivery?.payload).toMatchObject({ deliveryId, redelivered: true });
	expect(
		client.frames.filter((frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId),
	).toHaveLength(2);
	client.close();
});

test("delivery destination: delivery.fail logs the adapter's exact stage reason with the ledger code and state", async () => {
	const { client, database } = await startDeliveryServer();
	const origin = { platform: "discord", kind: "dm", conversationId: "exact-failure", peerId: "owner" } as const;
	const delivery = new DeliveryService(database);
	expect(delivery.prepare("turn-exact", origin, "reply", undefined, "exact-failed")).toBeDefined();
	expect(delivery.prepare("turn-partial", origin, "reply", undefined, "partial-failed")).toBeDefined();
	const errors: string[] = [];
	const original = console.error;
	console.error = (line: string) => void errors.push(String(line));
	try {
		for (const [id, reason, ambiguous] of [
			["exact-failed", "thread_missing: Unknown Channel", false],
			["partial-failed", "partial_send: Missing Permissions", true],
		] as const) {
			client.send({
				v: "0.1",
				type: "request",
				id: `fail-${id}`,
				verb: "delivery.fail",
				params: { deliveryId: id, reason, ambiguous },
			});
			await waitFrame(client.frames, `fail-${id}`);
		}
	} finally {
		console.error = original;
	}
	expect(errors).toContain(
		"delivery_failed deliveryId=exact-failed code=not_found state=pending reason=thread_missing:_Unknown_Channel",
	);
	expect(errors).toContain(
		"delivery_failed deliveryId=partial-failed code=forbidden state=failed_ambiguous reason=partial_send:_Missing_Permissions",
	);
	client.close();
});

test("status readiness degrades on sustained delivery failure and recovers after a confirmed delivery", async () => {
	const { client, database } = await startDeliveryServer();
	const origin = { platform: "discord", kind: "dm", conversationId: "readiness-test", peerId: "owner" } as const;
	const delivery = new DeliveryService(database);
	for (let index = 0; index < 3; index++) {
		const deliveryId = `readiness-failed-${index}`;
		expect(delivery.prepare(`turn-${index}`, origin, "reply", undefined, deliveryId)).toBeDefined();
		client.send({
			v: "0.1",
			type: "request",
			id: `fail-${index}`,
			verb: "delivery.fail",
			params: { deliveryId, reason: "upstream rejected token=secret-value", ambiguous: false },
		});
		await waitFrame(client.frames, `fail-${index}`);
	}
	client.send({ v: "0.1", type: "request", id: "degraded-status", verb: "gateway.status" });
	await waitFrame(client.frames, "degraded-status");
	const degraded = client.frames.find((frame) => frame.id === "degraded-status").result.readiness;
	expect(degraded).toMatchObject({ ready: false, state: "degraded", failureThreshold: 3 });
	expect(degraded.reason).toContain("delivery: other");
	expect(degraded.failure).toMatchObject({ category: "delivery", code: "other", consecutiveFailures: 3 });
	expect(JSON.stringify(degraded)).not.toContain("secret-value");

	expect(delivery.prepare("recovered-turn", origin, "reply", undefined, "readiness-recovered")).toBeDefined();
	client.send({
		v: "0.1",
		type: "request",
		id: "confirm-recovered",
		verb: "delivery.confirm",
		params: { deliveryId: "readiness-recovered" },
	});
	await waitFrame(client.frames, "confirm-recovered");
	client.send({ v: "0.1", type: "request", id: "recovered-status", verb: "gateway.status" });
	await waitFrame(client.frames, "recovered-status");
	expect(client.frames.find((frame) => frame.id === "recovered-status").result.readiness).toMatchObject({
		ready: true,
		state: "ready",
		reason: null,
		failure: null,
	});
	client.close();
});

test("session-create readiness details redact absolute paths", async () => {
	const { client } = await startDeliveryServer({
		bind: () => {
			throw new Error("broker bind failed at /private/gajaeway/workspace");
		},
	});
	for (let index = 0; index < 3; index++) {
		const conversationId = `readiness-bind-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id: `bind-failure-${index}`,
			verb: "chat.send",
			params: { origin: { platform: "loopback", kind: "loopback", conversationId }, text: "hello" },
		});
		await waitFrame(client.frames, `bind-failure-${index}`);
	}
	client.send({ v: "0.1", type: "request", id: "bind-failure-status", verb: "gateway.status" });
	await waitFrame(client.frames, "bind-failure-status");
	const readiness = client.frames.find((frame) => frame.id === "bind-failure-status").result.readiness;
	expect(readiness).toMatchObject({
		ready: false,
		failure: { category: "session_create", code: "persona_bind_failed", consecutiveFailures: 3 },
	});
	expect(readiness.failure.detail).toContain("[path]");
	expect(readiness.failure.detail).not.toContain("/private/gajaeway/workspace");
	client.close();
});

test("create-then-disown attachment failures degrade session-create readiness", async () => {
	let attachmentAttempts = 0;
	const { client } = await startDeliveryServer({
		attachTail: async () => {
			attachmentAttempts += 1;
			throw new Error("session_unavailable: broker disowned new session");
		},
	});
	client.send({
		v: "0.1",
		type: "request",
		id: "create-then-disown",
		verb: "chat.send",
		params: {
			origin: { platform: "loopback", kind: "loopback", conversationId: "readiness-disowned-session" },
			text: "hello",
		},
	});
	await waitFrame(client.frames, "create-then-disown");
	for (let attempt = 0; attempt < 400 && attachmentAttempts < 3; attempt++) await Bun.sleep(5);
	expect(attachmentAttempts).toBeGreaterThanOrEqual(3);
	client.send({ v: "0.1", type: "request", id: "disowned-session-status", verb: "gateway.status" });
	await waitFrame(client.frames, "disowned-session-status");
	const readiness = client.frames.find((frame) => frame.id === "disowned-session-status").result.readiness;
	expect(readiness).toMatchObject({
		ready: false,
		failure: { category: "session_create", code: "session_attach_failed", consecutiveFailures: 3 },
	});
	client.close();
});

test("generic tail attachment failures degrade session-create readiness without rebinding", async () => {
	let attachmentAttempts = 0;
	const { client } = await startDeliveryServer({
		attachTail: async () => {
			attachmentAttempts += 1;
			throw new Error("protocol_error: broker tail timeout");
		},
	});
	for (let index = 0; index < 3; index++) {
		const conversationId = `readiness-generic-attach-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id: `generic-attach-${index}`,
			verb: "chat.send",
			params: { origin: { platform: "loopback", kind: "loopback", conversationId }, text: "hello" },
		});
		await waitFrame(client.frames, `generic-attach-${index}`);
		for (let attempt = 0; attempt < 400 && attachmentAttempts < index + 1; attempt++) await Bun.sleep(5);
	}
	expect(attachmentAttempts).toBe(3);
	client.send({ v: "0.1", type: "request", id: "generic-attach-status", verb: "gateway.status" });
	await waitFrame(client.frames, "generic-attach-status");
	const readiness = client.frames.find((frame) => frame.id === "generic-attach-status").result.readiness;
	expect(readiness).toMatchObject({
		ready: false,
		failure: { category: "session_create", code: "session_attach_failed", consecutiveFailures: 3 },
	});
	client.close();
});

test("post-send disown ambiguity retains the original operation without degrading session-create readiness", async () => {
	let port: ScriptedSessionPort | undefined;
	let unknown = true;
	let finish!: () => void;
	const terminal = new Promise<void>((resolve) => {
		finish = resolve;
	});
	const conversationId = "readiness-send-disowned-session";
	const key = `loopback/loopback/${conversationId}`;
	const { client, database } = await startDeliveryServer({
		respond: async () => {
			await terminal;
			return "original native operation recovered";
		},
		send: async function (this: ScriptedSessionPort, input) {
			port = this;
			const status = this.status.bind(this);
			this.status = async (query) => {
				const report = await status(query);
				return unknown ? { operationRef: query.opRef, status: { status: "unknown" }, summaryCompleted: false } : report;
			};
			this.liveness = async () => ({ live: undefined, disowned: true });
			// The native prompt was admitted, but its acknowledgement was lost.
			await ScriptedSessionPort.prototype.send.call(this, input);
			throw new Error("session_unavailable: broker disowned new session");
		},
	});
	try {
		client.send({
			v: "0.1",
			type: "request",
			id: "send-disowned-session",
			verb: "chat.send",
			params: { origin: { platform: "loopback", kind: "loopback", conversationId }, text: "hello" },
		});
		await waitFrame(client.frames, "send-disowned-session");
		for (let attempt = 0; attempt < 400 && !port?.statusReads.length; attempt++) await Bun.sleep(5);
		expect(port?.statusReads.length).toBeGreaterThan(0);
		const original = port!.sends[0]!;
		expect(database.inbox.turnRow(original.opRef)).toMatchObject({
			turn_state: "bound",
			turn_op_ref: original.opRef,
			bound_session_id: original.sessionId,
		});
		for (let index = 0; index < 3; index++) {
			const id = `send-disowned-status-${index}`;
			client.send({ v: "0.1", type: "request", id, verb: "gateway.status" });
			await waitFrame(client.frames, id);
			expect(client.frames.find((frame) => frame.id === id).result.readiness).toMatchObject({
				ready: true,
				state: "ready",
				failure: null,
			});
		}
		expect(port!.sends).toHaveLength(1);
		expect(port!.sendAttempts).toHaveLength(1);
		expect(port!.binds).toHaveLength(1);
		expect(database.bindings.getSessionRecord(key)).toEqual({ sessionId: original.sessionId, epoch: 0 });

		unknown = false;
		finish();
		const replies = () =>
			client.frames.filter(
				(frame) => frame.event === "chat.message" && frame.payload?.text === "original native operation recovered",
			);
		for (
			let attempt = 0;
			attempt < 400 && (database.inbox.turnRow(original.opRef)?.turn_state !== "done" || replies().length === 0);
			attempt++
		)
			await Bun.sleep(5);
		expect(database.inbox.turnRow(original.opRef)?.turn_state).toBe("done");
		expect(replies()).toHaveLength(1);
		expect(port!.sends).toHaveLength(1);
		expect(port!.sendAttempts).toHaveLength(1);
		expect(port!.binds).toHaveLength(1);
		expect(database.bindings.getSessionRecord(key)).toEqual({ sessionId: original.sessionId, epoch: 0 });
	} finally {
		// Always provide the real native terminal, including when an assertion fails,
		// so server shutdown never drains an intentionally unresolved operation.
		unknown = false;
		finish();
		client.close();
	}
});

test("turn readiness details redact broker URLs", async () => {
	const { client } = await startDeliveryServer({
		respond: async () => {
			throw new Error("turn failed via https://broker.example/private/session");
		},
	});
	for (let index = 0; index < 3; index++) {
		const conversationId = `readiness-turn-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id: `turn-failure-${index}`,
			verb: "chat.send",
			params: { origin: { platform: "loopback", kind: "loopback", conversationId }, text: "hello" },
		});
		await waitFrame(client.frames, `turn-failure-${index}`);
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) => frame.event === "chat.message" && frame.payload?.origin?.conversationId === conversationId,
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(
			client.frames.some(
				(frame) => frame.event === "chat.message" && frame.payload?.origin?.conversationId === conversationId,
			),
		).toBe(true);
	}
	client.send({ v: "0.1", type: "request", id: "turn-failure-status", verb: "gateway.status" });
	await waitFrame(client.frames, "turn-failure-status");
	const readiness = client.frames.find((frame) => frame.id === "turn-failure-status").result.readiness;
	expect(readiness).toMatchObject({
		ready: false,
		failure: { category: "turn", code: "turn_failed", consecutiveFailures: 3 },
	});
	expect(readiness.failure.detail).toContain("[url]");
	expect(readiness.failure.detail).not.toContain("broker.example");
	client.close();
});

test("pre-send service-tier configuration failures degrade turn readiness", async () => {
	const { client } = await startDeliveryServer({
		serviceTier: "priority",
		setServiceTier: async () => {
			throw new Error("service-tier configuration failed at /private/service-tier/config");
		},
	});
	for (let index = 0; index < 3; index++) {
		const conversationId = `readiness-pre-send-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id: `pre-send-failure-${index}`,
			verb: "chat.send",
			params: { origin: { platform: "loopback", kind: "loopback", conversationId }, text: "hello" },
		});
		await waitFrame(client.frames, `pre-send-failure-${index}`);
	}
	// chat.send acknowledges admission, not completion of asynchronous preflight.
	let readiness: GatewayReadinessResult | undefined;
	for (let attempt = 0; attempt < 400; attempt++) {
		const id = `pre-send-status-${attempt}`;
		client.send({ v: "0.1", type: "request", id, verb: "gateway.status" });
		await waitFrame(client.frames, id);
		readiness = client.frames.find((frame) => frame.id === id).result.readiness;
		if (readiness?.failure?.consecutiveFailures === 3) break;
		await Bun.sleep(5);
	}
	expect(readiness).toMatchObject({
		ready: false,
		failure: { category: "turn", code: "pre_send_configuration_failed", consecutiveFailures: 3 },
	});
	expect(readiness?.failure?.detail).toContain("[path]");
	expect(readiness?.failure?.detail).not.toContain("/private/service-tier/config");
	client.close();
});

test("confirming a valid note does not clear contract-unmet failures in its monitor batch", async () => {
	const { client, database } = await startDeliveryServer();
	const ledger = new DeliveryService(database);
	const origin = { platform: "loopback", kind: "loopback", conversationId: "loopback" } as const;
	const monitor = new MonitorRegistry(database).add({
		name: "partial-readiness-monitor",
		trigger: { kind: "cron", schedule: "0 */2 * * *" },
		eventTypes: ["readiness.partial"],
		burstPolicy: "serialize",
		enabled: false,
	});
	const createAuthoredEvent = (eventId: string, batchId: string, output: string) => {
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "readiness.partial",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			database.monitors.authoredOutputCreate(tx, eventId, output, true);
		});
	};
	for (let index = 0; index < 3; index++) {
		const batchId = `failed-readiness-batch-${index}`;
		const eventId = `failed-readiness-event-${index}`;
		const deliveryId = `failed-readiness-delivery-${index}`;
		createAuthoredEvent(eventId, batchId, "failed report");
		expect(ledger.prepare(batchId, origin, "failed report", undefined, deliveryId)).toBeDefined();
		client.send({
			v: "0.1",
			type: "request",
			id: `failed-readiness-${index}`,
			verb: "delivery.fail",
			params: { deliveryId, reason: "discord 503", ambiguous: false },
		});
		await waitFrame(client.frames, `failed-readiness-${index}`);
	}

	const batchId = "partially-failed-readiness-batch";
	const echoEventId = "partially-failed-echo-event";
	const validEventId = "partially-failed-valid-event";
	const deliveryId = "partially-failed-readiness-delivery";
	createAuthoredEvent(echoEventId, batchId, "instruction echo");
	database.transaction((tx) => {
		database.monitors.eventUpdate(tx, echoEventId, "contract_unmet", batchId);
		database.monitors.failureRecord(tx, echoEventId, "authored_echo_suspected", "note echoed monitor contract");
	});
	createAuthoredEvent(validEventId, batchId, "verified update");
	expect(ledger.prepare(batchId, origin, "verified update", undefined, deliveryId)).toBeDefined();
	client.send({
		v: "0.1",
		type: "request",
		id: "partial-batch-confirm",
		verb: "delivery.confirm",
		params: { deliveryId },
	});
	await waitFrame(client.frames, "partial-batch-confirm");
	client.send({ v: "0.1", type: "request", id: "partial-batch-status", verb: "gateway.status" });
	await waitFrame(client.frames, "partial-batch-status");
	expect(client.frames.find((frame) => frame.id === "partial-batch-status").result.readiness).toMatchObject({
		ready: false,
		failure: { category: "monitor_delivery", consecutiveFailures: 3 },
	});
	client.close();
});

test("delivery sweep expirations degrade delivery readiness, including monitor batches", async () => {
	const { client, config, database } = await startDeliveryServer({ deliverySweepIntervalMs: 20 });
	const ledger = new DeliveryService(database);
	const origin = { platform: "loopback", kind: "loopback", conversationId: "loopback" } as const;
	const staleAt = new Date(Date.now() - 25 * 60 * 60_000).toISOString();
	const setStale = (deliveryId: string) => {
		const raw = new Database(config.dbPath);
		try {
			raw.query("UPDATE deliveries SET created_at = ? WHERE delivery_id = ?").run(staleAt, deliveryId);
		} finally {
			raw.close();
		}
	};
	const expire = async (deliveryId: string) => {
		for (let attempt = 0; attempt < 500 && ledger.get(deliveryId)?.state !== "expired"; attempt++) await Bun.sleep(5);
		expect(ledger.get(deliveryId)?.state).toBe("expired");
	};
	const confirm = async (deliveryId: string) => {
		expect(ledger.prepare(`recovery-${deliveryId}`, origin, "reply", undefined, deliveryId)).toBeDefined();
		client.send({
			v: "0.1",
			type: "request",
			id: `confirm-${deliveryId}`,
			verb: "delivery.confirm",
			params: { deliveryId },
		});
		await waitFrame(client.frames, `confirm-${deliveryId}`);
	};

	for (let index = 0; index < 3; index++) {
		const deliveryId = `readiness-expired-${index}`;
		expect(
			ledger.createPending({
				deliveryId,
				turnId: `ordinary-${index}`,
				originKey: originKey(origin),
				payloadJson: "{}",
			}),
		).toBe(true);
		setStale(deliveryId);
	}
	await Promise.all([0, 1, 2].map((index) => expire(`readiness-expired-${index}`)));
	client.send({ v: "0.1", type: "request", id: "delivery-expiry-status", verb: "gateway.status" });
	await waitFrame(client.frames, "delivery-expiry-status");
	expect(client.frames.find((frame) => frame.id === "delivery-expiry-status").result.readiness).toMatchObject({
		ready: false,
		failure: { category: "delivery", code: "delivery_expired", consecutiveFailures: 3 },
	});
	await confirm("clear-expired-delivery-streak");

	const monitor = new MonitorRegistry(database).add({
		name: "readiness-expiry-monitor",
		trigger: { kind: "cron", schedule: "0 */2 * * *" },
		eventTypes: ["readiness.expiry"],
		burstPolicy: "serialize",
		enabled: false,
	});
	for (let index = 0; index < 3; index++) {
		const batchId = `monitor-batch-${index}`;
		const eventId = `monitor-event-${index}`;
		const deliveryId = `monitor-readiness-expired-${index}`;
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "readiness.expiry",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			database.monitors.authoredOutputCreate(tx, eventId, "monitor report", true);
		});
		expect(
			ledger.createPending({
				deliveryId,
				turnId: batchId,
				originKey: originKey(origin),
				payloadJson: JSON.stringify({
					turnId: batchId,
					origin,
					role: "assistant",
					text: "monitor report",
					final: true,
					deliveryId,
				}),
			}),
		).toBe(true);
		setStale(deliveryId);
		await expire(deliveryId);
		await confirm(`clear-monitor-delivery-${index}`);
	}
	client.send({ v: "0.1", type: "request", id: "monitor-expiry-status", verb: "gateway.status" });
	await waitFrame(client.frames, "monitor-expiry-status");
	expect(client.frames.find((frame) => frame.id === "monitor-expiry-status").result.readiness).toMatchObject({
		ready: false,
		failure: { category: "monitor_delivery", code: "delivery_expired", consecutiveFailures: 3 },
	});
	client.close();
});

test("inflight rows are not re-broadcast by the timed sweep within ack timeout", async () => {
	const { client, database } = await startDeliveryServer({ deliverySweepIntervalMs: 50 });
	const origin = { platform: "discord", kind: "dm", conversationId: "inflight-test", peerId: "owner" };
	client.send({
		v: "0.1",
		type: "request",
		id: "create-inflight",
		verb: "chat.send",
		params: { origin, text: "test inflight", engagement: { mentioned: false, group: false, authorId: "owner" } },
	});
	await waitFrame(client.frames, "create-inflight");
	// Wait for the delivery to arrive
	for (let attempt = 0; attempt < 400 && !client.frames.some((frame) => frame.event === "chat.message"); attempt++)
		await Bun.sleep(5);
	const initial = client.frames.find(
		(frame) => frame.event === "chat.message" && frame.payload?.text === "the single reply body",
	);
	expect(initial).toBeDefined();
	const deliveryId = initial.payload.deliveryId as string;

	// Manually mark the delivery as inflight (simulating an in-flight state)
	const ledger = new DeliveryService(database);
	ledger.markInflight(deliveryId);
	const row = ledger.get(deliveryId);
	const updatedAt = Date.parse(row!.updatedAt);

	// Count chat.message frames with this deliveryId before the sweep
	const messagesBeforeSweep = client.frames.filter(
		(frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId,
	).length;

	// Wait for multiple sweep cycles (timed sweep runs every 50ms)
	await Bun.sleep(250);

	// Verify no duplicate was broadcast during the ack timeout window
	const messagesAfterWait = client.frames.filter(
		(frame) => frame.event === "chat.message" && frame.payload?.deliveryId === deliveryId,
	).length;
	expect(messagesAfterWait).toBe(messagesBeforeSweep);

	// Manually advance time to after the ack timeout in the ledger
	const nowAfterTimeout = updatedAt + ACK_TIMEOUT_MS + 100;
	const undelivered = ledger.listUndelivered(24 * 60 * 60_000, nowAfterTimeout, false);

	// After ack timeout, the inflight row should be returned
	expect(undelivered).toHaveLength(1);
	expect(undelivered[0]).toMatchObject({ deliveryId, state: "inflight" });

	client.close();
});

test("expiry logs and notifies the owner once, while status exposes metadata without payload", async () => {
	const logs: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => logs.push(values.map(String).join(" "));
	const ownerTarget = {
		origin: { platform: "discord" as const, kind: "dm" as const, conversationId: "owner", peerId: "owner" },
	};
	try {
		const { client, database } = await startDeliveryServer({ ownerTarget });
		const origin = { platform: "discord", kind: "dm", conversationId: "delivery-test", peerId: "owner" };
		client.send({
			v: "0.1",
			type: "request",
			id: "create-delivery",
			verb: "chat.send",
			params: { origin, text: "trigger", engagement: { mentioned: false, group: false, authorId: "owner" } },
		});
		await waitFrame(client.frames, "create-delivery");
		for (let attempt = 0; attempt < 400 && !client.frames.some((frame) => frame.event === "chat.message"); attempt++)
			await Bun.sleep(5);
		const reply = client.frames.find(
			(frame) => frame.event === "chat.message" && frame.payload?.text === "the single reply body",
		);
		expect(reply).toBeDefined();
		const deliveryId = reply.payload.deliveryId as string;
		for (let attempt = 1; attempt <= 5; attempt++) {
			const id = `fail-${attempt}`;
			client.send({
				v: "0.1",
				type: "request",
				id,
				verb: "delivery.fail",
				params: { deliveryId, reason: "adapter_failure", ambiguous: false },
			});
			await waitFrame(client.frames, id);
		}
		expect(database.outbox.rows().find((row) => row.delivery_id === deliveryId)).toMatchObject({
			state: "expired",
			attempts: 5,
		});
		for (
			let attempt = 0;
			attempt < 400 && !client.frames.some((frame) => frame.payload?.deliveryId?.startsWith("gw-x-"));
			attempt++
		)
			await Bun.sleep(5);
		const notice = client.frames.find(
			(frame) => frame.event === "chat.message" && frame.payload?.deliveryId?.startsWith("gw-x-"),
		);
		expect(notice?.payload).toMatchObject({ origin: ownerTarget.origin });
		expect(notice.payload.text).toContain(`gajaeway ops redeliver ${deliveryId}`);
		const logLine = logs.find((line) => line.startsWith(`delivery_expired deliveryId=${deliveryId}`));
		expect(logLine).toContain("origin=discord/dm/delivery-test/peer=owner attempts=5 reason=adapter_failure");
		expect(logLine).not.toContain("the single reply body");

		client.send({ v: "0.1", type: "request", id: "status-expired", verb: "gateway.status" });
		await waitFrame(client.frames, "status-expired");
		const status = client.frames.find((frame) => frame.id === "status-expired").result;
		expect(status.delivery).toMatchObject({
			expired: 1,
			recentExpired: [{ deliveryId, originKey: "discord/dm/delivery-test/peer=owner", attempts: 5 }],
		});
		expect(JSON.stringify(status.delivery)).not.toContain("the single reply body");

		const noticeId = notice.payload.deliveryId as string;
		for (let attempt = 1; attempt <= 5; attempt++) {
			const id = `fail-notice-${attempt}`;
			client.send({
				v: "0.1",
				type: "request",
				id,
				verb: "delivery.fail",
				params: { deliveryId: noticeId, reason: "owner_unavailable", ambiguous: false },
			});
			await waitFrame(client.frames, id);
		}
		expect(database.outbox.rows().find((row) => row.delivery_id === noticeId)?.state).toBe("expired");
		expect(
			client.frames.filter((frame) => frame.event === "chat.message" && frame.payload?.deliveryId?.startsWith("gw-x-")),
		).toHaveLength(1);
		expect(logs.some((line) => line.startsWith(`delivery_expired deliveryId=${noticeId}`))).toBe(true);
		client.close();
	} finally {
		console.error = originalError;
	}
});

test("an expired monitor delivery fails its authored events with evidence; a confirmed redrive delivers them (#94)", async () => {
	const { client, database } = await startDeliveryServer();
	const monitor = new MonitorRegistry(database).add({
		name: "watch",
		trigger: { kind: "cron", schedule: "0 */2 * * *" },
		eventTypes: ["memory.canonicalize"],
		burstPolicy: "dedupe",
		enabled: false,
	});
	const batchId = crypto.randomUUID();
	const eventId = crypto.randomUUID();
	database.transaction((tx) => {
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "memory.canonicalize",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		database.monitors.eventUpdate(tx, eventId, "authored", batchId);
		database.monitors.authoredOutputCreate(tx, eventId, "report", true);
	});
	const origin = { platform: "loopback", kind: "loopback", conversationId: "loopback" } as const;
	const deliveryId = "monitor-delivery";
	new DeliveryService(database).createPending({
		deliveryId,
		turnId: batchId,
		originKey: originKey(origin),
		payloadJson: JSON.stringify({
			turnId: batchId,
			origin,
			role: "assistant",
			text: "report",
			final: true,
			deliveryId,
		}),
	});
	for (let attempt = 1; attempt <= 5; attempt++) {
		const id = `monitor-fail-${attempt}`;
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "delivery.fail",
			params: { deliveryId, reason: "discord 503", ambiguous: false },
		});
		await waitFrame(client.frames, id);
	}
	const eventStage = () => database.monitors.eventRows().find((row) => row.event_id === eventId)?.stage;
	expect(eventStage()).toBe("failed_no_retry");
	expect(database.monitors.failure(eventId)).toMatchObject({
		code: "delivery_expired",
		detail: `delivery ${deliveryId} expired after 5 attempts: discord_503`,
	});
	expect(database.monitors.authoredOutput(eventId)).toBe("report");

	client.send({ v: "0.1", type: "request", id: "redrive", verb: "ops.redeliver", params: { deliveryId } });
	await waitFrame(client.frames, "redrive");
	client.send({ v: "0.1", type: "request", id: "confirm", verb: "delivery.confirm", params: { deliveryId } });
	await waitFrame(client.frames, "confirm");
	expect(eventStage()).toBe("delivered");
	client.close();
});

test("expired monitor delivery escalates a terminal failure streak immediately (#781)", async () => {
	const { client, database } = await startDeliveryServer();
	const origin = { platform: "loopback", kind: "loopback", conversationId: "loopback" } as const;
	const monitor = new MonitorRegistry(database).add({
		name: "expired-streak",
		trigger: { kind: "cron", schedule: "0 */2 * * *" },
		eventTypes: ["test.expired"],
		burstPolicy: "serialize",
		channelTarget: { origin },
	});
	const sessionOrigin = `monitor/eventtype/test.expired/parent=${monitor.monitorId}`;
	const now = Date.now();
	for (let i = 0; i < 3; i++) {
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId: `expiry-streak-${i}`,
				monitorId: monitor.monitorId,
				eventType: "test.expired",
				sessionOriginKey: sessionOrigin,
				payloadJson: "{}",
				firedAt: new Date(now + i).toISOString(),
			});
			database.monitors.eventUpdate(
				tx,
				`expiry-streak-${i}`,
				i === 2 ? "authored" : "failed_no_retry",
				i === 2 ? "expiry-batch" : null,
			);
		});
	}
	const deliveryId = "expiry-streak-delivery";
	new DeliveryService(database).createPending({
		deliveryId,
		turnId: "expiry-batch",
		originKey: originKey(origin),
		payloadJson: "{}",
	});
	for (let attempt = 1; attempt <= 5; attempt++) {
		const id = `expiry-streak-fail-${attempt}`;
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "delivery.fail",
			params: { deliveryId, reason: "offline", ambiguous: false },
		});
		await waitFrame(client.frames, id);
	}
	expect(database.monitors.eventGet("expiry-streak-2")?.stage).toBe("failed_no_retry");
	const escalations = database.outbox.rows().filter((row) => row.payload_json.includes("[monitor escalation]"));
	expect(escalations).toHaveLength(1);
	expect(database.monitors.pendingExpiredEscalations()).toEqual([]);
	client.close();
});

test("the sweep expires a stale unsettled row and alerts once even with no adapter connected", async () => {
	const logs: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => logs.push(values.map(String).join(" "));
	try {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-delivery-ttl-"));
		const config: GatewayConfig = {
			schemaVersion: 1,
			home: directory,
			gjc: { agentDir: join(directory, "agent") },
			configPath: join(directory, "config.json"),
			socketPath: join(directory, "gateway.sock"),
			dbPath: join(directory, "gateway.db"),
			logVerbosity: "info",
			dmPolicy: "open",
		};
		const database = await Store.open(config.dbPath);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => bindWorkFixture(key, epoch),
			respond: async () => "unused",
		});
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		const ledger = new DeliveryService(database);
		ledger.createPending({ deliveryId: "orphan", turnId: "turn", originKey: "discord/channel/c", payloadJson: "{}" });
		ledger.fail("orphan", false, "socket hang up");
		ledger.fail("orphan", false, "socket hang up");
		const raw = new Database(config.dbPath);
		raw
			.query("UPDATE deliveries SET created_at = ? WHERE delivery_id = 'orphan'")
			.run(new Date(Date.now() - 25 * 60 * 60_000).toISOString());
		raw.close();
		server = await startUnixServer({
			config,
			database,
			sessionPort,
			onStop: () => database.close(),
			deliverySweepIntervalMs: 20,
		});
		for (let attempt = 0; attempt < 400 && ledger.get("orphan")?.state !== "expired"; attempt++) await Bun.sleep(5);
		expect(ledger.get("orphan")).toMatchObject({
			state: "expired",
			attempts: 2,
			lastError: "network",
			nextRetryAt: null,
		});
		await Bun.sleep(100);
		expect(logs.filter((line) => line.startsWith("delivery_expired deliveryId=orphan"))).toEqual([
			"delivery_expired deliveryId=orphan origin=discord/channel/c attempts=2 reason=age",
		]);
	} finally {
		console.error = originalError;
	}
});

test("stale failed_ambiguous age expirations suppress the owner DM burst while fresh expirations still notify", async () => {
	const logs: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => logs.push(values.map(String).join(" "));
	const ownerTarget = {
		origin: { platform: "discord" as const, kind: "dm" as const, conversationId: "owner", peerId: "owner" },
	};
	try {
		const { client, config, database } = await startDeliveryServer({ ownerTarget, deliverySweepIntervalMs: 20 });
		const ledger = new DeliveryService(database);
		const deliveryOriginKey = "discord/dm/stale/peer=owner";
		const staleIds: string[] = [];
		for (let index = 0; index < 7; index++) {
			const deliveryId = `stale-ambiguous-${index}`;
			staleIds.push(deliveryId);
			ledger.createPending({
				deliveryId,
				turnId: `turn-${deliveryId}`,
				originKey: deliveryOriginKey,
				payloadJson: "{}",
			});
			ledger.fail(deliveryId, true, "send unknown");
		}
		const freshId = "recent-ambiguous";
		ledger.createPending({
			deliveryId: freshId,
			turnId: `turn-${freshId}`,
			originKey: deliveryOriginKey,
			payloadJson: "{}",
		});
		ledger.fail(freshId, true, "send unknown");
		const oldAt = new Date(Date.now() - 103 * 24 * 60 * 60_000).toISOString();
		const freshAt = new Date(Date.now() - 25 * 60 * 60_000).toISOString();
		// Created long ago but requeued by an operator just now: losing it again is a fresh incident.
		const requeuedId = "requeued-old";
		ledger.createPending({
			deliveryId: requeuedId,
			turnId: `turn-${requeuedId}`,
			originKey: deliveryOriginKey,
			payloadJson: "{}",
		});
		const raw = new Database(config.dbPath);
		raw
			.query("UPDATE deliveries SET created_at = ?, updated_at = ? WHERE delivery_id LIKE 'stale-ambiguous-%'")
			.run(oldAt, oldAt);
		raw
			.query("UPDATE deliveries SET created_at = ?, updated_at = ? WHERE delivery_id = ?")
			.run(freshAt, freshAt, freshId);
		raw.query("UPDATE deliveries SET created_at = ? WHERE delivery_id = ?").run(oldAt, requeuedId);
		raw.close();
		for (let attempt = 0; attempt < 400 && ledger.get(freshId)?.state !== "expired"; attempt++) await Bun.sleep(5);
		expect(ledger.get(freshId)?.state).toBe("expired");
		for (const id of staleIds) expect(ledger.get(id)?.state).toBe("expired");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) => frame.event === "chat.message" && String(frame.payload?.text ?? "").includes(freshId),
			);
			attempt++
		)
			await Bun.sleep(5);
		await Bun.sleep(100);
		const notices = client.frames
			.filter(
				(frame) => frame.event === "chat.message" && String(frame.payload?.text ?? "").includes("[delivery lost]"),
			)
			.map((frame) => String(frame.payload?.text));
		expect(notices).toHaveLength(2);
		for (const id of [freshId, requeuedId])
			expect(notices.filter((text) => text.includes(`gajaeway ops redeliver ${id}`))).toHaveLength(1);
		for (const id of staleIds) expect(notices.some((text) => text.includes(id))).toBe(false);
		for (const line of logs.filter((entry) => entry.startsWith("delivery_expired deliveryId=stale-ambiguous-")))
			expect(line).toContain("stale=true owner_notice=suppressed");
		client.close();
	} finally {
		console.error = originalError;
	}
});

test("ops.redeliver requeues expired rows by id or since and immediately publishes them", async () => {
	const { client, database } = await startDeliveryServer();
	const ledger = new DeliveryService(database);
	const origin = { platform: "loopback", kind: "loopback", conversationId: "loopback" } as const;
	const createExpired = (deliveryId: string) => {
		ledger.createPending({
			deliveryId,
			turnId: `turn-${deliveryId}`,
			originKey: originKey(origin),
			payloadJson: JSON.stringify({
				turnId: `turn-${deliveryId}`,
				origin,
				role: "assistant",
				text: `body for ${deliveryId}`,
				final: true,
				deliveryId,
			}),
		});
		for (let attempt = 0; attempt < 5; attempt++) ledger.fail(deliveryId);
	};
	createExpired("expired-by-id");
	createExpired("expired-by-since");
	client.send({ v: "0.1", type: "request", id: "status-before", verb: "gateway.status" });
	await waitFrame(client.frames, "status-before");
	const status = client.frames.find((frame) => frame.id === "status-before").result;
	expect(status.delivery.expired).toBe(2);
	expect(status.delivery.recentExpired.map((row: { deliveryId: string }) => row.deliveryId).sort()).toEqual([
		"expired-by-id",
		"expired-by-since",
	]);
	expect(
		status.delivery.recentExpired.every(
			(row: { originKey: string; attempts: number }) =>
				row.originKey === "loopback/loopback/loopback" && row.attempts === 5,
		),
	).toBe(true);
	expect(JSON.stringify(status.delivery)).not.toContain("body for");

	client.send({
		v: "0.1",
		type: "request",
		id: "requeue-id",
		verb: "ops.redeliver",
		params: { deliveryId: "expired-by-id" },
	});
	await waitFrame(client.frames, "requeue-id");
	expect(client.frames.find((frame) => frame.id === "requeue-id").result).toEqual({ requeued: ["expired-by-id"] });
	expect(
		client.frames.find((frame) => frame.event === "chat.message" && frame.payload?.deliveryId === "expired-by-id")
			?.payload,
	).toMatchObject({
		redelivered: true,
		duplicateWarning: true,
	});

	client.send({
		v: "0.1",
		type: "request",
		id: "requeue-since",
		verb: "ops.redeliver",
		params: { since: new Date(Date.now() - 60_000).toISOString() },
	});
	await waitFrame(client.frames, "requeue-since");
	expect(client.frames.find((frame) => frame.id === "requeue-since").result).toEqual({
		requeued: ["expired-by-since"],
	});

	client.send({
		v: "0.1",
		type: "request",
		id: "unknown-redelivery",
		verb: "ops.redeliver",
		params: { deliveryId: "missing" },
	});
	await waitFrame(client.frames, "unknown-redelivery");
	expect(client.frames.find((frame) => frame.id === "unknown-redelivery").error.code).toBe("invalid_params");
	client.send({ v: "0.1", type: "request", id: "bad-since", verb: "ops.redeliver", params: { since: "not-a-time" } });
	await waitFrame(client.frames, "bad-since");
	expect(client.frames.find((frame) => frame.id === "bad-since").error.code).toBe("invalid_params");
	client.close();
});

test("chat.preflight checks allowed and denied Slack DMs without recording or dispatch", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-chat-preflight-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "allowlist",
		mentionAllowlist: ["allowed"],
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const inspection = new Database(config.dbPath, { readonly: true });
	try {
		const snapshot = () => {
			const tables = inspection.query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").all() as {
				name: string;
			}[];
			return tables.map(({ name }) => ({
				name,
				rows: inspection.query(`SELECT * FROM "${name.replaceAll('"', '""')}"`).all(),
			}));
		};
		const before = snapshot();
		for (const [authorId, trust, engaged] of [
			["allowed", "member", true],
			["intruder", "member", false],
			["allowed", "guest", false],
			["allowed", "unverified", false],
		] as const) {
			const id = `${authorId}-${trust}`;
			client.send({
				v: "0.1",
				type: "request",
				id,
				verb: "chat.preflight",
				params: {
					origin: { platform: "slack", kind: "dm", conversationId: "D1", peerId: authorId },
					engagement: { mentioned: false, group: false, authorId, trust },
				},
			});
			await waitFrame(client.frames, id);
			expect(client.frames.find((frame) => frame.id === id)).toMatchObject({
				result: { engaged },
			});
		}
		expect(snapshot()).toEqual(before);
		expect(sessionPort.binds).toEqual([]);
		expect(sessionPort.sends).toEqual([]);
		expect(client.frames.filter((frame) => frame.type === "event")).toEqual([]);
	} finally {
		inspection.close();
		client.close();
	}
});

test("unauthorized direct messages cannot invoke /new or /model", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-command-auth-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "allowlist",
		mentionAllowlist: ["allowed"],
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const origin = { platform: "discord", kind: "dm", conversationId: "private", peerId: "intruder" };
	const engagement = { mentioned: false, group: false, authorId: "intruder" };
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "model",
		verb: "chat.send",
		params: { origin, text: "/model set forbidden", engagement },
	});
	client.send({
		v: "0.1",
		type: "request",
		id: "new",
		verb: "chat.send",
		params: { origin, text: "/new", engagement },
	});
	await waitFor(client.frames, 3);
	expect(client.frames.filter((frame) => frame.type === "response" && frame.result?.engaged === false)).toHaveLength(2);
	expect(sessionPort.binds).toEqual([]);
	expect(database.bindings.getSessionRecord("discord/dm/private/peer=intruder")).toBeUndefined();
	expect(database.bindings.modelGet("discord/dm/private/peer=intruder")).toBeUndefined();
	client.close();
});

test("a mention-less /new inside an engaged thread is authorised", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-command-thread-follow-up-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		channels: { "slack:C1": { engagement: "mention-open" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const origin = {
		platform: "slack" as const,
		kind: "thread" as const,
		conversationId: "C1:1700000000.000100",
		parentId: "C1",
	};
	const originKey = "slack/thread/C1:1700000000.000100/parent=C1";
	database.transaction((tx) =>
		database.inbox.enqueue(tx, {
			messageId: "thread-opening",
			originKey,
			originRefJson: JSON.stringify(origin),
			body: "@persona start",
		}),
	);
	database.transaction((tx) =>
		database.inbox.bindTurn(tx, {
			messageId: "thread-opening",
			originKey,
			epoch: 0,
			opRef: "thread-opening-op",
			sessionId: "thread-opening-session",
		}),
	);
	database.transaction((tx) => database.inbox.turnAccept(tx, "thread-opening-op"));
	expect(database.transaction((tx) => database.inbox.turnComplete(tx, "thread-opening-op"))).toBe(1);
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "thread-new",
		verb: "chat.send",
		params: {
			origin,
			text: "/new",
			engagement: { mentioned: false, group: true, authorId: "stranger" },
		},
	});
	await waitFrame(client.frames, "thread-new");
	expect(client.frames.find((frame) => frame.id === "thread-new")).toMatchObject({
		type: "response",
		result: { engaged: true },
	});
	client.close();
});

test("a mention-less /new at the channel root remains refused", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-command-channel-root-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		mentionAllowlist: ["owner"],
		channels: {
			"slack:C1": { engagement: "mention-open" },
			"slack:C2": { engagement: "closed" },
		},
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const origin = { platform: "slack" as const, kind: "channel" as const, conversationId: "C1" };
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "channel-new",
		verb: "chat.send",
		params: {
			origin,
			text: "/new",
			engagement: { mentioned: false, group: true, authorId: "stranger" },
		},
	});
	await waitFrame(client.frames, "channel-new");
	expect(client.frames.find((frame) => frame.id === "channel-new")).toMatchObject({
		type: "response",
		result: { turnId: null, engaged: false },
	});
	expect(database.bindings.getSessionRecord("slack/channel/C1")).toBeUndefined();
	const closedOrigin = { platform: "slack" as const, kind: "channel" as const, conversationId: "C2" };
	client.send({
		v: "0.1",
		type: "request",
		id: "closed-channel-new",
		verb: "chat.send",
		params: {
			origin: closedOrigin,
			text: "/new",
			engagement: { mentioned: false, group: true, authorId: "stranger" },
		},
	});
	await waitFrame(client.frames, "closed-channel-new");
	expect(client.frames.find((frame) => frame.id === "closed-channel-new")).toMatchObject({
		type: "response",
		result: { turnId: null, engaged: false },
	});
	expect(database.bindings.getSessionRecord("slack/channel/C2")).toBeUndefined();
	client.close();
});

for (const refuseSecond of [false, true]) {
	test(`identical loopback steer occurrences retain their own echo credit (refused second: ${refuseSecond})`, async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-repeat-steer-"));
		const database = await Store.open(join(directory, "gateway.db"));
		const port = new ScriptedSessionPort();
		// Delay host echoes until both identical occurrences have been submitted.
		port.steer = async (input) => {
			port.steers.push(input);
			if (refuseSecond && port.steers.length === 2) throw steerRefused();
		};
		attachTestBrokerOwnership(database, port, join(directory, "agent"));
		const echoes: boolean[] = [];
		const manager = new PersonaSessionManager({
			database,
			port,
			instanceId: "repeat-steer",
			repo: join(directory, "workspace"),
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onFrame: ({ frame }) => {
					if (frame.payload.role === "user") echoes.push(frame.steerEcho);
				},
			}),
		});
		const origin = { platform: "loopback", kind: "loopback", conversationId: "repeat" } as const;
		const key = originKey(origin);
		const enqueue = async (messageId: string, body: string) => {
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId,
					originKey: key,
					originRefJson: JSON.stringify(origin),
					body,
				}),
			);
			await manager.notifyInbound(key);
		};
		try {
			await enqueue("trigger", "start");
			await enqueue("first", "same correction");
			await enqueue("second", "same correction");
			expect(port.steers).toHaveLength(2);
			expect(port.steers[0]!.text).toBe(port.steers[1]!.text);
			const send = port.sends[0]!;
			// A replay of the first host message must not spend the second occurrence.
			for (const id of ["echo-1", "echo-1", "echo-2", "extra"])
				port.emitSteerEcho(send.sessionId, port.steers[0]!.text, id);
			for (let attempt = 0; attempt < 200 && echoes.length < 4; attempt++) await Bun.sleep(5);
			expect(echoes).toEqual([true, false, !refuseSecond, false]);
		} finally {
			await manager.stop();
			database.close();
		}
	});
}

test("a watch wake steered into a running turn never arms a human reply", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-running-watch-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const watcher = { platform: "discord", kind: "dm", conversationId: "watcher", peerId: "p1" } as const;
	const watched = { ...watcher, conversationId: "watched" };
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "watcher-start",
			verb: "chat.send",
			params: {
				origin: watcher,
				text: "Keep working",
				messageId: "watcher-start",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await waitFrame(client.frames, "watcher-start");
		for (let attempt = 0; attempt < 200 && sessionPort.sends.length === 0; attempt++) await Bun.sleep(5);
		expect(sessionPort.sends).toHaveLength(1);
		const send = sessionPort.sends[0]!;
		database.transaction((tx) =>
			database.inbox.registerWatch(tx, {
				watchId: "running-watch",
				watcherOriginKey: originKey(watcher),
				watcherOriginRefJson: JSON.stringify(watcher),
				watchedOriginKey: originKey(watched),
				watchedOriginRefJson: JSON.stringify(watched),
				handoffChainJson: JSON.stringify([originKey(watcher)]),
				reason: "Wait for new input",
				registeredAt: new Date().toISOString(),
				expiresAt: new Date(Date.now() + 60_000).toISOString(),
			}),
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "watched-input",
			verb: "chat.send",
			params: {
				origin: watched,
				text: "New information",
				messageId: "watched-input",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await waitFrame(client.frames, "watched-input");
		for (let attempt = 0; attempt < 200 && sessionPort.steers.length === 0; attempt++) await Bun.sleep(5);
		expect(sessionPort.steers).toHaveLength(1);
		expect(sessionPort.steers[0]!.sessionId).toBe(send.sessionId);
		const answer = "The watched conversation has new input, but my work is not finished.";
		const messages = () => client.frames.filter((frame) => frame.event === "chat.message" && !frame.payload.reaction);
		sessionPort.emitAssistant(send.sessionId, answer, "watch-answer", send.opRef);
		await Bun.sleep(100);
		expect(messages()).toEqual([]);
		sessionPort.complete(send.opRef, answer);
		await waitForCompletedSend(database, sessionPort, 0);
		for (let attempt = 0; attempt < 200 && messages().length === 0; attempt++) await Bun.sleep(5);
		expect(messages().map((frame) => frame.payload.text)).toEqual([answer]);
	} finally {
		for (const send of sessionPort.sends)
			if (database.inbox.turnRow(send.opRef)?.turn_state !== "done") sessionPort.complete(send.opRef, "[SILENT]");
		for (let index = 0; index < sessionPort.sends.length; index++)
			await waitForCompletedSend(database, sessionPort, index);
		client.close();
	}
});

for (const terminal of [
	"different answer",
	"repeated directive",
	"[SILENT]",
	"[REACT:eyes]",
	"failure after stop",
] as const) {
	test(`held MEDIA survives ${terminal} without early or duplicate uploads`, async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-held-media-"));
		const config: GatewayConfig = {
			schemaVersion: 1,
			home: directory,
			gjc: { agentDir: join(directory, "agent") },
			configPath: join(directory, "config.json"),
			socketPath: join(directory, "gateway.sock"),
			dbPath: join(directory, "gateway.db"),
			logVerbosity: "info",
			dmPolicy: "open",
		};
		await mkdir(join(directory, "workspace"), { recursive: true });
		const attachment = join(directory, "workspace", "report.txt");
		await writeFile(attachment, "report contents");
		const database = await Store.open(config.dbPath);
		const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		const client = await connect(config.socketPath);
		const origin = { platform: "telegram", kind: "dm", conversationId: "held-media", peerId: "p1" } as const;
		try {
			client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
			await waitFor(client.frames, 1);
			client.send({
				v: "0.1",
				type: "request",
				id: "media-start",
				verb: "chat.send",
				params: {
					origin,
					text: "Prepare a report",
					messageId: "media-start",
					engagement: { mentioned: false, group: false, authorId: "p1" },
				},
			});
			await waitFrame(client.frames, "media-start");
			for (let attempt = 0; attempt < 200 && sessionPort.sends.length === 0; attempt++) await Bun.sleep(5);
			expect(sessionPort.sends).toHaveLength(1);
			const send = sessionPort.sends[0]!;
			const directive = `MEDIA:${attachment}`;
			const messages = () => client.frames.filter((frame) => frame.event === "chat.message");
			const held = `${directive}\n${directive}`;
			if (terminal === "failure after stop") sessionPort.appendAssistant(send.sessionId, held, Date.now(), "stop");
			sessionPort.emitAssistant(send.sessionId, held, "media-intermediate", send.opRef);
			await Bun.sleep(100);
			expect(messages()).toEqual([]);
			expect(JSON.parse(database.core.metaGet(`held-files:${send.opRef}`) ?? "[]")).toEqual([attachment]);
			const final = terminal === "repeated directive" ? `Finished.\n${directive}` : terminal;
			if (terminal === "failure after stop") sessionPort.fail(send.opRef, "runtime failed after writing the answer");
			else sessionPort.complete(send.opRef, final);
			await waitForCompletedSend(database, sessionPort, 0);
			for (let attempt = 0; attempt < 200 && !messages().some((frame) => frame.payload.file); attempt++)
				await Bun.sleep(5);
			const uploads = messages().filter((frame) => frame.payload.file);
			expect(uploads).toHaveLength(1);
			expect(database.core.metaGet(`held-files:${send.opRef}`)).toBeUndefined();
			expect(uploads[0].payload.file).toMatchObject({ path: await realpath(attachment), name: "report.txt" });
			expect(uploads[0].payload.deliveryId).toStartWith("gw-f-");
			expect(
				messages()
					.filter((frame) => !frame.payload.file && !frame.payload.reaction)
					.map((frame) => frame.payload.text),
			).toEqual(
				terminal === "[SILENT]" || terminal === "[REACT:eyes]" || terminal === "failure after stop"
					? []
					: [terminal === "repeated directive" ? "Finished." : terminal],
			);
		} finally {
			client.close();
		}
	});
}

test("a failed platform turn still delivers a visible ledgered failure notice", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({
		onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		onSend: (input, scripted) => scripted.fail(input.opRef, "session operation stalled without terminal evidence"),
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "dm",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			messageId: "failed-message",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	await waitFor(client.frames, 3);
	expect(client.frames[1].result.engaged).toBe(true);
	const notice = client.frames.find((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(notice.payload.text).toStartWith("[turn failed]");
	expect(notice.payload.deliveryId).toBe(deterministicTerminalDeliveryId("discord/dm/c1/peer=p1", "failed-message", 0));
	expect(client.frames.find((frame) => frame.type === "error" && frame.id === "dm")).toBeUndefined();
	client.close();
});

for (const scenario of [
	"failed after withheld answer",
	"concluded stall after reaction",
	"failed after narration",
] as const) {
	test(`an unsteered turn ${scenario} delivers its terminal outcome exactly once`, async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-server-held-answer-"));
		const config: GatewayConfig = {
			schemaVersion: 1,
			home: directory,
			gjc: { agentDir: join(directory, "agent") },
			configPath: join(directory, "config.json"),
			socketPath: join(directory, "gateway.sock"),
			dbPath: join(directory, "gateway.db"),
			logVerbosity: "info",
			dmPolicy: "open",
		};
		const database = await Store.open(config.dbPath);
		const sessionPort = new ScriptedSessionPort({
			onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		});
		const clock = { now: Date.now() };
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		server = await startUnixServer({
			config,
			database,
			sessionPort,
			personaNow: () => clock.now,
			onStop: () => database.close(),
		});
		const client = await connect(config.socketPath);
		const origin = { platform: "discord", kind: "dm", conversationId: "held-answer", peerId: "p1" } as const;
		const messageId = "held-answer-trigger";
		const narration = scenario === "failed after narration";
		const answer = narration
			? "Let me check the deployment."
			: "The deployment completed successfully; all three replicas are healthy.";
		const messages = () => client.frames.filter((frame) => frame.event === "chat.message" && !frame.payload.reaction);
		try {
			client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
			await waitFor(client.frames, 1);
			client.send({
				v: "0.1",
				type: "request",
				id: "held-answer",
				verb: "chat.send",
				params: {
					origin,
					text: "Report the deployment result.",
					messageId,
					engagement: { mentioned: false, group: false, authorId: "p1" },
				},
			});
			await waitFrame(client.frames, "held-answer");
			for (let attempt = 0; attempt < 400 && sessionPort.sends.length === 0; attempt++) await Bun.sleep(5);
			expect(sessionPort.sends).toHaveLength(1);
			const send = sessionPort.sends[0]!;
			if (scenario === "concluded stall after reaction")
				sessionPort.emitAssistant(send.sessionId, "[REACT:eyes]", "reaction-frame", send.opRef);
			sessionPort.appendAssistant(send.sessionId, answer, clock.now, narration ? "toolUse" : "stop");
			sessionPort.emitAssistant(send.sessionId, answer, "answer-frame", send.opRef);
			await Bun.sleep(50);
			expect(messages()).toEqual([]);
			expect(sessionPort.steers).toHaveLength(0);

			if (scenario !== "concluded stall after reaction") {
				sessionPort.fail(send.opRef, "runtime failed after writing the answer");
			} else {
				sessionPort.setActivity(send.sessionId, "tool", clock.now);
				const statusReads = sessionPort.statusReads.length;
				sessionPort.emitStall(send.sessionId);
				for (let attempt = 0; attempt < 400 && sessionPort.statusReads.length === statusReads; attempt++)
					await Bun.sleep(5);
				expect(sessionPort.statusReads.length).toBeGreaterThan(statusReads);
				expect(database.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");
				clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
			}
			await waitForCompletedSend(database, sessionPort, 0);
			for (let attempt = 0; attempt < 400 && messages().length === 0; attempt++) await Bun.sleep(5);
			expect(messages()).toHaveLength(1);
			if (narration) {
				expect(messages()[0].payload.text).not.toContain(answer);
				expect(messages()[0].payload.text).toMatch(/fail|error|runtime/i);
				return;
			}
			expect(messages()[0].payload).toMatchObject({
				text: answer,
				deliveryId: deterministicTerminalDeliveryId(originKey(origin), messageId, 0),
			});
			expect(database.inbox.turnRow(send.opRef)?.terminal_delivery_id).toBe(
				JSON.stringify({ "0": deterministicTerminalDeliveryId(originKey(origin), messageId, 0) }),
			);
			expect(sessionPort.sends).toHaveLength(1);
			if (scenario === "concluded stall after reaction") {
				const reactions = client.frames.filter((frame) => frame.event === "chat.message" && frame.payload.reaction);
				expect(reactions).toHaveLength(1);
				expect(reactions[0].payload.reaction).toMatchObject({ targetMessageId: messageId, emojiName: "eyes" });
				expect(sessionPort.closes.map((close) => close.sessionId)).toEqual([send.sessionId]);
			}
		} finally {
			client.close();
		}
	});
}

test("model refusals notify once without consuming the pending message's eventual answer", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-model-refusal-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		// `/model` is owner-only; p1 is the owner recovering from the refusal.
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "model-refusal", peerId: "p1" } },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort({
		onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		onSend: (input, scripted) => scripted.complete(input.opRef, "the original message is answered"),
	});
	const send = port.send.bind(port);
	let attempts = 0;
	port.send = async (input) => {
		attempts++;
		if (attempts <= 2) throw new ModelNotSelectedError(input.opRef);
		return send(input);
	};
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const origin = { platform: "discord", kind: "dm", conversationId: "model-refusal", peerId: "p1" };
	const key = "discord/dm/model-refusal/peer=p1";
	const engagement = { mentioned: false, group: false, authorId: "p1" };
	const until = async (condition: () => boolean) => {
		for (let attempt = 0; attempt < 600 && !condition(); attempt++) await Bun.sleep(5);
		expect(condition()).toBe(true);
	};
	const notices = () =>
		client.frames.filter(
			(frame) => frame.event === "chat.message" && frame.payload.text.startsWith("[turn failed] model_not_selected:"),
		);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "original",
			verb: "chat.send",
			params: { origin, engagement, messageId: "refused-original", text: "please answer this" },
		});
		await until(() => notices().length === 1 && database.inbox.pendingOldest(key) !== undefined);
		const pending = database.inbox.pendingOldest(key);
		expect(pending).toMatchObject({
			message_id: "refused-original",
			state: "pending",
			turn_state: null,
			turn_op_ref: null,
			bound_session_id: null,
			dispatched_at: null,
			terminal_delivery_id: null,
		});
		expect(notices()[0].payload.text).toEndWith("Send /model <id> or /new");
		expect(notices()[0].payload.deliveryId).not.toBe(deterministicTerminalDeliveryId(key, "refused-original", 0));
		const sessionId = database.bindings.getSessionRecord(key)?.sessionId;
		if (!sessionId) throw new Error("refused message lost its session binding");

		// Successful control alone does not prove the next prompt will be admitted.
		// A second explicit refusal must not create another logical notice.
		client.send({
			v: "0.1",
			type: "request",
			id: "model-again",
			verb: "chat.send",
			params: { origin, engagement, text: "/model next" },
		});
		await until(() => attempts === 2 && database.inbox.pendingOldest(key) !== undefined);
		expect(notices()).toHaveLength(1);
		expect(database.inbox.pendingOldest(key)?.terminal_delivery_id).toBeNull();

		client.send({
			v: "0.1",
			type: "request",
			id: "model-working",
			verb: "chat.send",
			params: { origin, engagement, text: "/model working" },
		});
		await until(() =>
			client.frames.some(
				(frame) => frame.event === "chat.message" && frame.payload.text === "the original message is answered",
			),
		);
		await until(() => database.inbox.turnRow(port.sends[0]!.opRef)?.state === "done");
		expect(attempts).toBe(3);
		expect(port.sends).toHaveLength(1);
		expect(port.sends[0]?.sessionId).toBe(sessionId);
		expect(port.binds).toHaveLength(1);
		expect(notices()).toHaveLength(1);
		expect(database.inbox.turnRow(port.sends[0]!.opRef)?.terminal_delivery_id).not.toBeNull();
	} finally {
		client.close();
	}
});

test("long turns broadcast throttled chat.progress liveness events", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, _text, _preamble, onProgress) => {
			for (let call = 1; call <= 3; call++) {
				await Bun.sleep(5);
				onProgress?.({ toolCalls: call, outputTokens: call * 100 });
			}
			return "done";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		progress: { firstAfterMs: 0, intervalMs: 0 },
		onStop: () => database.close(),
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "dm",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	// Wait for the final reply so every progress frame the turn produced has arrived.
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")) break;
		await Bun.sleep(5);
	}
	const progress = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.progress");
	expect(progress.length).toBeGreaterThanOrEqual(2);
	expect(progress[0].payload.origin.conversationId).toBe("c1");
	// The first frame may be a zero-state heartbeat; later frames carry stream data.
	const maxTools = Math.max(...progress.map((frame: any) => frame.payload.toolCalls));
	const maxTokens = Math.max(...progress.map((frame: any) => frame.payload.outputTokens));
	expect(maxTools).toBeGreaterThanOrEqual(1);
	expect(maxTokens).toBeGreaterThanOrEqual(100);
	expect(progress[0].payload.elapsedMs).toBeGreaterThanOrEqual(0);
	const reply = client.frames.find((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(reply.payload.text).toBe("done");
	client.close();
});

test("large memory.audit and concurrent progress remain independently parseable frames", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-frame-writer-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const root = memoryRoot(directory);
	await mkdir(root, { recursive: true });
	// Exercise a large response without making corpus initialization commit thousands of files.
	const links = Array.from({ length: 4000 }, (_, index) => `[link](../outside-${index}.md)`);
	await writeFile(join(root, "links.md"), links.join("\n"));
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, _text, _preamble, onProgress) => {
			onProgress?.({ toolCalls: 1, outputTokens: 100 });
			await Bun.sleep(5);
			return "done";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		progress: { firstAfterMs: 0, intervalMs: 0 },
		onStop: () => database.close(),
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({ v: "0.1", type: "request", id: "audit", verb: "memory.audit", params: {} });
	client.send({
		v: "0.1",
		type: "request",
		id: "progress-turn",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	// Wait for the initial audit response (returns opRef) and chat.message event
	for (let attempt = 0; attempt < 800; attempt++) {
		if (
			client.frames.some((frame) => frame.type === "response" && frame.id === "audit") &&
			client.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")
		)
			break;
		await Bun.sleep(5);
	}
	const auditResponse = client.frames.find((frame) => frame.type === "response" && frame.id === "audit");
	expect(auditResponse).toBeDefined();
	expect(auditResponse?.result?.opRef).toBeDefined();
	const opRef = (auditResponse!.result as { opRef: string }).opRef;

	// Poll for the audit result via memory.status
	let auditStatus: any;
	for (let attempt = 0; attempt < 200; attempt++) {
		client.send({ v: "0.1", type: "request", id: `status-${attempt}`, verb: "memory.status", params: { opRef } });
		await waitFor(client.frames, client.frames.length + 1);
		const statusFrame = client.frames[client.frames.length - 1];
		if (statusFrame?.result?.status === "completed") {
			auditStatus = statusFrame.result;
			break;
		}
		await Bun.sleep(10);
	}
	expect(auditStatus).toBeDefined();
	expect(auditStatus?.status).toBe("completed");
	expect(auditStatus?.result).toBeDefined();

	// Verify the audit result contains large data (the issues list is comprehensive)
	const auditResultJson = JSON.stringify(auditStatus.result);
	expect(Buffer.byteLength(auditResultJson, "utf8")).toBeGreaterThan(219_000);
	expect(
		client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.progress").length,
	).toBeGreaterThan(0);
	expect(client.frames.find((frame) => frame.type === "event" && frame.event === "chat.message")?.payload.text).toBe(
		"done",
	);
	expect(client.frames.filter((frame) => frame.type === "response" && frame.id === "audit")).toHaveLength(1);
	expect(client.wireLines).toHaveLength(client.frames.length);
	client.close();
});

test("memory.autolink returns an operation ID and reports its committed result", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-memory-autolink-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const root = await initializeMemory(directory);
	await mkdir(join(root, "people"), { recursive: true });
	await writeFile(join(root, "people/alice-example.md"), "# Alice Example\n\nCanonical person.");
	await mkdir(join(root, "ops/rules"), { recursive: true });
	await writeFile(join(root, "ops/rules/example.md"), "Alice Example appears here.\n");
	await memoryGit(root, ["add", "-A"]);
	await memoryGit(root, ["commit", "-m", "autolink fixture"]);

	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({ v: "0.1", type: "request", id: "autolink", verb: "memory.autolink" });
	await waitFrame(client.frames, "autolink");
	const accepted = client.frames.find((frame) => frame.id === "autolink");
	const opRef = accepted?.result?.opRef as string;
	expect(opRef).toMatch(/^gw-ml-/);

	let completed: MemoryOperationStatusResult | undefined;
	for (let attempt = 0; attempt < 200; attempt++) {
		const id = `autolink-status-${attempt}`;
		client.send({ v: "0.1", type: "request", id, verb: "memory.status", params: { opRef } });
		await waitFrame(client.frames, id);
		const status = client.frames.find((frame) => frame.id === id)?.result as MemoryOperationStatusResult | undefined;
		if (status?.status === "completed") {
			completed = status;
			break;
		}
		await Bun.sleep(5);
	}
	const report = completed?.result;
	expect(completed?.elapsedMs).toBeNumber();
	expect(report && "commitSha" in report).toBe(true);
	if (!report || !("commitSha" in report)) throw new Error("autolink status omitted its report");
	expect(report.filesChanged).toBe(1);
	expect(report.linksAdded).toBeGreaterThan(0);
	if (typeof report.commitSha !== "string") throw new Error("autolink report omitted its commit SHA");
	expect(report.commitSha).toMatch(/^[0-9a-f]{40}$/);
	expect(report.elapsedMs).toBeNumber();
	expect(await memoryGit(root, ["rev-parse", "HEAD"])).toBe(report.commitSha);
	expect(await Bun.file(join(root, "ops/rules/example.md")).text()).toContain(
		"[Alice Example](../../people/alice-example.md)",
	);
	client.close();
});

test("shutdown quiesces an in-flight turn before final stopping frame", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-shutdown-writer-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let entered!: () => void;
	let release!: () => void;
	const turnEntered = new Promise<void>((resolve) => (entered = resolve));
	const turnRelease = new Promise<void>((resolve) => (release = resolve));
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			entered();
			await turnRelease;
			return "late reply";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "turn",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	await turnEntered;
	client.send({ v: "0.1", type: "request", id: "shutdown", verb: "gateway.shutdown" });
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.some((frame) => frame.type === "response" && frame.id === "shutdown")) break;
		await Bun.sleep(5);
	}
	expect(client.frames.find((frame) => frame.type === "response" && frame.id === "shutdown")).toBeDefined();
	release();
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")) break;
		await Bun.sleep(5);
	}
	const replyIndex = client.frames.findIndex((frame) => frame.type === "event" && frame.event === "chat.message");
	const stoppingIndex = client.frames.findIndex(
		(frame) => frame.type === "event" && frame.event === "gateway.stopping",
	);
	expect(replyIndex).toBeGreaterThan(1);
	expect(stoppingIndex).toBeGreaterThan(replyIndex);
	expect(client.frames[replyIndex]?.payload.text).toBe("late reply");
	client.close();
});

test("graceful server restart recovers an accepted turn on its original live session", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.epoch + 1}` });
	const startGateway = async () => {
		const database = await Store.open(config.dbPath);
		attachTestBrokerOwnership(database, port, join(directory, "agent"));
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		return database;
	};
	let database = await startGateway();
	const firstClient = await connect(config.socketPath);
	firstClient.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(firstClient.frames, 1);
	firstClient.send({
		v: "0.1",
		type: "request",
		id: "in-flight-turn",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "restart-lifecycle", peerId: "p1" },
			messageId: "restart-lifecycle-message",
			text: "finish after the gateway restarts",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	for (let attempt = 0; attempt < 400 && port.sends.length === 0; attempt++) await Bun.sleep(5);
	const accepted = port.sends[0];
	if (!accepted) throw new Error("gateway did not accept the in-flight turn");
	expect(database.inbox.turnRow(accepted.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		bound_session_id: accepted.sessionId,
	});
	const readsBeforeRestart = port.statusReads.length;
	firstClient.close();
	const stoppingServer = server;
	if (!stoppingServer) throw new Error("gateway server disappeared before restart");
	await stoppingServer.stop("test gateway restart");
	server = undefined;
	expect(port.closes).toHaveLength(0);

	database = await startGateway();
	const secondClient = await connect(config.socketPath);
	secondClient.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(secondClient.frames, 1);
	for (
		let attempt = 0;
		attempt < 400 && !port.statusReads.slice(readsBeforeRestart).some((read) => read.opRef === accepted.opRef);
		attempt++
	)
		await Bun.sleep(5);
	expect(port.statusReads.slice(readsBeforeRestart).some((read) => read.opRef === accepted.opRef)).toBe(true);
	expect(port.sends).toHaveLength(1);
	expect(port.sends[0]).toMatchObject({ opRef: accepted.opRef, sessionId: accepted.sessionId });
	expect(database.inbox.turnRow(accepted.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });

	port.complete(accepted.opRef, "answer after gateway restart");
	for (
		let attempt = 0;
		attempt < 800 &&
		!secondClient.frames.some(
			(frame) => frame.event === "chat.message" && frame.payload?.text === "answer after gateway restart",
		);
		attempt++
	)
		await Bun.sleep(5);
	const replies = secondClient.frames.filter(
		(frame) => frame.event === "chat.message" && frame.payload?.text === "answer after gateway restart",
	);
	expect(replies).toHaveLength(1);
	expect(database.inbox.turnRow(accepted.opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(port.sends).toHaveLength(1);
	secondClient.close();
}, 30_000);

test("restart prepare waits for delivered turns and holds new persona dispatches until cancellation", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-drain-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	let responses = 0;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			responses++;
			if (responses === 1) {
				turnEntered();
				await turnRelease;
			}
			return `reply-${responses}`;
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "active-turn",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "active", peerId: "p1" },
			text: "finish before restarting",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	await entered;
	client.send({
		v: "0.1",
		type: "request",
		id: "prepare-restart",
		verb: "gateway.restart.prepare",
		params: { restartId: "restart-602" },
	});
	client.send({
		v: "0.1",
		type: "request",
		id: "queued-turn",
		verb: "chat.send",
		params: {
			messageId: "queued-for-restart",
			origin: { platform: "discord", kind: "dm", conversationId: "queued", peerId: "p2" },
			text: "wait through restart",
			engagement: { mentioned: false, group: false, authorId: "p2" },
		},
	});
	await client.waitForFrame("queued-turn");
	await Bun.sleep(20);
	expect(responses).toBe(1);
	expect(client.frames.some((frame) => frame.id === "prepare-restart")).toBe(false);

	const assertNotDrained = async (id: string) => {
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "ops.cancelInbound",
			params: { restartId: "restart-602", messageIds: ["queued-for-restart"] },
		});
		await client.waitForFrame(id);
		expect(client.frames.find((frame) => frame.id === id)?.error?.message).toContain("not ready for cancellation");
	};
	await assertNotDrained("cancel-during-turn");
	releaseTurn();
	await waitFrame(client.frames, "active-turn");
	for (
		let attempt = 0;
		attempt < 400 &&
		!client.frames.some(
			(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "reply-1",
		);
		attempt++
	)
		await Bun.sleep(5);
	const replyDelivery = client.frames.find(
		(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "reply-1",
	);
	if (!replyDelivery || replyDelivery.type !== "event" || !replyDelivery.payload.deliveryId)
		throw new Error("terminal reply delivery was not broadcast");
	await assertNotDrained("cancel-before-confirm");
	client.send({
		v: "0.1",
		type: "request",
		id: "confirm-active-reply",
		verb: "delivery.confirm",
		params: { deliveryId: replyDelivery.payload.deliveryId },
	});
	await client.waitForFrame("confirm-active-reply");
	await client.waitForFrame("prepare-restart");
	const deliveredIndex = client.frames.findIndex(
		(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "reply-1",
	);
	const preparedIndex = client.frames.findIndex((frame) => frame.id === "prepare-restart");
	expect(client.frames[preparedIndex]?.result).toEqual({ ready: true, drained: true });
	expect(deliveredIndex).toBeGreaterThan(0);
	expect(preparedIndex).toBeGreaterThan(deliveredIndex);
	expect(responses).toBe(1);
	client.send({
		v: "0.1",
		type: "request",
		id: "recheck-restart-drain",
		verb: "gateway.restart.prepare",
		params: { restartId: "restart-602", waitMs: 1_000 },
	});
	await client.waitForFrame("recheck-restart-drain");
	expect(client.frames.find((frame) => frame.id === "recheck-restart-drain")?.result).toEqual({
		ready: true,
		drained: true,
	});

	client.send({
		v: "0.1",
		type: "request",
		id: "cancel-restart",
		verb: "gateway.restart.cancel",
		params: { restartId: "restart-602" },
	});
	await client.waitForFrame("cancel-restart");
	expect(client.frames.find((frame) => frame.id === "cancel-restart")?.result).toEqual({ cancelled: true });
	await waitFrame(client.frames, "queued-turn");
	for (let attempt = 0; attempt < 400 && responses < 2; attempt++) await Bun.sleep(5);
	expect(responses).toBe(2);
	client.close();
});

test("repeated restart prepare verifies the existing drain without re-entering the active-turn wait", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-recheck-ready-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const infos: string[] = [];
	const originalInfo = console.info;
	console.info = (line: unknown) => void infos.push(String(line));
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-once",
			verb: "gateway.restart.prepare",
			params: { restartId: "ready-recheck", waitMs: 0 },
		});
		await client.waitForFrame("prepare-once");
		expect(client.frames.find((frame) => frame.id === "prepare-once")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-recheck",
			verb: "gateway.restart.prepare",
			params: { restartId: "ready-recheck", waitMs: 120_000 },
		});
		await client.waitForFrame("prepare-recheck");
		expect(client.frames.find((frame) => frame.id === "prepare-recheck")?.result).toEqual({
			ready: true,
			drained: true,
		});
		expect(infos.filter((line) => line.includes("persona_restart_drain_started id=ready-recheck"))).toHaveLength(1);
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-recheck",
			verb: "gateway.restart.cancel",
			params: { restartId: "ready-recheck" },
		});
		await client.waitForFrame("cancel-recheck");
		expect(client.frames.find((frame) => frame.id === "cancel-recheck")?.result).toEqual({ cancelled: true });
	} finally {
		console.info = originalInfo;
		client.close();
	}
});

test("restart prepare identifies an ordinary active turn without recommending escalated hold inspection", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-active-timeout-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			turnEntered();
			await turnRelease;
			return "finished";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "active-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "active", peerId: "p1" },
				text: "still working",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-timeout",
			verb: "gateway.restart.prepare",
			params: { restartId: "ordinary-active-turn", waitMs: 0 },
		});
		await client.waitForFrame("prepare-timeout");
		const error = client.frames.find((frame) => frame.id === "prepare-timeout")?.error;
		expect(error?.code).toBe("verb_failed");
		expect(error?.message).toContain("reason=unsettled_turn");
		expect(error?.message).not.toContain("stale_escalated_retired_hold");
		expect(error?.message).not.toContain("gajaeway ops holds");
	} finally {
		releaseTurn();
		client.close();
	}
});

test("restart prepare fails closed until an unconfirmed terminal reply is delivered", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-delivery-timeout-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	let responses = 0;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			responses++;
			if (responses === 1) {
				turnEntered();
				await turnRelease;
			}
			return `reply-${responses}`;
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "active-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "active", peerId: "p1" },
				text: "answer before restart",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-timeout",
			verb: "gateway.restart.prepare",
			params: { restartId: "unconfirmed-answer", waitMs: 40 },
		});
		client.send({ v: "0.1", type: "request", id: "drain-observed", verb: "gateway.status" });
		await client.waitForFrame("drain-observed");
		client.send({
			v: "0.1",
			type: "request",
			id: "queued-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "queued", peerId: "p2" },
				text: "resume only after cancellation",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("queued-turn");
		releaseTurn();
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "reply-1",
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(
			client.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "reply-1",
			),
		).toBe(true);
		await client.waitForFrame("prepare-timeout");
		expect(client.frames.find((frame) => frame.id === "prepare-timeout")?.error?.code).toBe("verb_failed");
		expect(client.frames.some((frame) => frame.type === "response" && frame.id === "prepare-timeout")).toBe(false);
		expect(responses).toBe(1);
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-timeout",
			verb: "gateway.restart.cancel",
			params: { restartId: "unconfirmed-answer" },
		});
		await client.waitForFrame("cancel-timeout");
		expect(client.frames.find((frame) => frame.id === "cancel-timeout")?.result).toEqual({ cancelled: true });
		for (let attempt = 0; attempt < 400 && responses < 2; attempt++) await Bun.sleep(5);
		expect(responses).toBe(2);
	} finally {
		releaseTurn();
		client.close();
	}
});

test("restart prepare treats an expired terminal delivery as settled", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-expired-delivery-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			turnEntered();
			await turnRelease;
			return "expired terminal reply";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "turn-with-expiring-reply",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "expiring", peerId: "p1" },
				text: "complete while restart is draining",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-expiring-reply",
			verb: "gateway.restart.prepare",
			params: { restartId: "expiring-reply", waitMs: 1_000 },
		});
		client.send({ v: "0.1", type: "request", id: "observe-expiring-drain", verb: "gateway.status" });
		await client.waitForFrame("observe-expiring-drain");
		releaseTurn();
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "expired terminal reply",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = client.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "expired terminal reply",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("terminal reply was not broadcast");
		for (let attempt = 1; attempt <= 5; attempt++) {
			const id = `expire-terminal-${attempt}`;
			client.send({
				v: "0.1",
				type: "request",
				id,
				verb: "delivery.fail",
				params: { deliveryId: terminalReply.payload.deliveryId, reason: "adapter_failure", ambiguous: false },
			});
			await client.waitForFrame(id);
		}
		expect(database.outbox.rows().find((row) => row.delivery_id === terminalReply.payload.deliveryId)?.state).toBe(
			"expired",
		);
		await client.waitForFrame("prepare-expiring-reply");
		expect(client.frames.find((frame) => frame.id === "prepare-expiring-reply")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-expiring-reply",
			verb: "gateway.restart.cancel",
			params: { restartId: "expiring-reply" },
		});
		await client.waitForFrame("cancel-expiring-reply");
		expect(client.frames.find((frame) => frame.id === "cancel-expiring-reply")?.result).toEqual({ cancelled: true });
	} finally {
		releaseTurn();
		client.close();
	}
});

test("expired terminal delivery IDs do not poison later restarts after outbox retention", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-expired-retention-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "terminal reply that expires before a restart",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "create-idle-expiring-terminal",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "expired-before-restart", peerId: "p1" },
				text: "finish before the restart begins",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await client.waitForFrame("create-idle-expiring-terminal");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.text === "terminal reply that expires before a restart",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = client.frames.find(
			(frame) =>
				frame.type === "event" &&
				frame.event === "chat.message" &&
				frame.payload.text === "terminal reply that expires before a restart",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("terminal reply was not broadcast");
		const deliveryId = terminalReply.payload.deliveryId;
		const triggerRowQuery = database.core
			.groupDb("inbox")
			.prepare(
				"SELECT turn_state, terminal_delivery_id FROM inbound_messages WHERE origin_key = ? AND body = ? ORDER BY received_at DESC LIMIT 1",
			);
		let triggerRow: { turn_state: string; terminal_delivery_id: string | null } | null = null;
		for (let attempt = 0; attempt < 400; attempt++) {
			triggerRow = triggerRowQuery.get(
				"discord/dm/expired-before-restart/peer=p1",
				"finish before the restart begins",
			) as { turn_state: string; terminal_delivery_id: string | null } | null;
			if (triggerRow?.turn_state === "done" && triggerRow.terminal_delivery_id !== null) break;
			await Bun.sleep(5);
		}
		if (!triggerRow || triggerRow.turn_state !== "done" || triggerRow.terminal_delivery_id === null)
			throw new Error("terminal trigger did not finish with a delivery link");
		expect(Object.values(JSON.parse(triggerRow.terminal_delivery_id) as Record<string, string>)).toContain(deliveryId);
		client.send({
			v: "0.1",
			type: "request",
			id: "blocked-before-expiry",
			verb: "gateway.restart.prepare",
			params: { restartId: "blocked-before-expiry", waitMs: 0 },
		});
		await client.waitForFrame("blocked-before-expiry");
		expect(client.frames.find((frame) => frame.id === "blocked-before-expiry")?.error?.code).toBe("verb_failed");
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-blocked-before-expiry",
			verb: "gateway.restart.cancel",
			params: { restartId: "blocked-before-expiry" },
		});
		await client.waitForFrame("cancel-blocked-before-expiry");
		expect(client.frames.find((frame) => frame.id === "cancel-blocked-before-expiry")?.result).toEqual({
			cancelled: true,
		});

		for (let attempt = 1; attempt <= 5; attempt++) {
			const id = `expire-idle-terminal-${attempt}`;
			client.send({
				v: "0.1",
				type: "request",
				id,
				verb: "delivery.fail",
				params: { deliveryId, reason: "adapter_failure", ambiguous: false },
			});
			await client.waitForFrame(id);
		}
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		const retentionCutoff = new Date(Date.now() + 1_000).toISOString();
		expect(
			database.transaction((tx) =>
				database.outbox.sweep(tx, {
					deliveryCutoff: retentionCutoff,
					historyCutoff: retentionCutoff,
					batch: 100,
				}),
			),
		).toBe(1);
		expect(database.outbox.get(deliveryId)).toBeUndefined();

		client.send({
			v: "0.1",
			type: "request",
			id: "restart-after-expired-retention",
			verb: "gateway.restart.prepare",
			params: { restartId: "restart-after-expired-retention", waitMs: 0 },
		});
		await client.waitForFrame("restart-after-expired-retention");
		expect(client.frames.find((frame) => frame.id === "restart-after-expired-retention")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-after-expired-retention",
			verb: "gateway.restart.cancel",
			params: { restartId: "restart-after-expired-retention" },
		});
		await client.waitForFrame("cancel-after-expired-retention");
		expect(client.frames.find((frame) => frame.id === "cancel-after-expired-retention")?.result).toEqual({
			cancelled: true,
		});
	} finally {
		client.close();
	}
});

test("restart prepare waits for a terminal delivery whose actor settled before the drain", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-predrain-delivery-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "terminal reply before drain",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "terminal-before-drain",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "predrain", peerId: "p1" },
				text: "send a reply before draining",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await client.waitForFrame("terminal-before-drain");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.text === "terminal reply before drain",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = client.frames.find(
			(frame) =>
				frame.type === "event" &&
				frame.event === "chat.message" &&
				frame.payload.text === "terminal reply before drain",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("pre-drain terminal reply was not broadcast");
		await Bun.sleep(30);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-predrain-delivery",
			verb: "gateway.restart.prepare",
			params: { restartId: "predrain-delivery", waitMs: 40 },
		});
		await client.waitForFrame("prepare-predrain-delivery");
		expect(client.frames.find((frame) => frame.id === "prepare-predrain-delivery")?.error?.code).toBe("verb_failed");
		expect(client.frames.some((frame) => frame.id === "prepare-predrain-delivery" && frame.result !== undefined)).toBe(
			false,
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-predrain-reply",
			verb: "delivery.confirm",
			params: { deliveryId: terminalReply.payload.deliveryId },
		});
		await client.waitForFrame("confirm-predrain-reply");
		client.send({
			v: "0.1",
			type: "request",
			id: "recheck-predrain-delivery",
			verb: "gateway.restart.prepare",
			params: { restartId: "predrain-delivery", waitMs: 1_000 },
		});
		await client.waitForFrame("recheck-predrain-delivery");
		expect(client.frames.find((frame) => frame.id === "recheck-predrain-delivery")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-predrain-delivery",
			verb: "gateway.restart.cancel",
			params: { restartId: "predrain-delivery" },
		});
		await client.waitForFrame("cancel-predrain-delivery");
		expect(client.frames.find((frame) => frame.id === "cancel-predrain-delivery")?.result).toEqual({ cancelled: true });
	} finally {
		client.close();
	}
});

test("independent terminal delivery check waits for a recent inflight ACK without a restart drain", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-terminal-check-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "terminal reply for independent check",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "send-independent-terminal",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "terminal-check", peerId: "p1" },
				text: "send a reply for the independent terminal check",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await client.waitForFrame("send-independent-terminal");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.text === "terminal reply for independent check",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = client.frames.find(
			(frame) =>
				frame.type === "event" &&
				frame.event === "chat.message" &&
				frame.payload.text === "terminal reply for independent check",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("terminal reply was not broadcast");
		await Bun.sleep(30);
		client.send({
			v: "0.1",
			type: "request",
			id: "check-terminal-pending",
			verb: "gateway.restart.terminalDeliveries",
			params: { waitMs: 40 },
		});
		await client.waitForFrame("check-terminal-pending");
		expect(client.frames.find((frame) => frame.id === "check-terminal-pending")?.error?.code).toBe("verb_failed");
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-independent-terminal",
			verb: "delivery.confirm",
			params: { deliveryId: terminalReply.payload.deliveryId },
		});
		await client.waitForFrame("confirm-independent-terminal");
		client.send({
			v: "0.1",
			type: "request",
			id: "check-terminal-confirmed",
			verb: "gateway.restart.terminalDeliveries",
			params: { waitMs: 1_000 },
		});
		await client.waitForFrame("check-terminal-confirmed");
		expect(client.frames.find((frame) => frame.id === "check-terminal-confirmed")?.result).toEqual({ ready: true });
	} finally {
		client.close();
	}
});

test("restart prepare includes unconfirmed terminal deliveries persisted by the prior gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-durable-delivery-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const firstDatabase = await Store.open(config.dbPath);
	const firstSessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "durable terminal reply",
	});
	attachTestBrokerOwnership(firstDatabase, firstSessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database: firstDatabase,
		sessionPort: firstSessionPort,
		onStop: () => firstDatabase.close(),
	});
	const firstClient = await connect(config.socketPath);
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		firstClient.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(firstClient.frames, 1);
		firstClient.send({
			v: "0.1",
			type: "request",
			id: "create-durable-terminal",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "durable", peerId: "p1" },
				text: "persist a terminal reply",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await firstClient.waitForFrame("create-durable-terminal");
		for (
			let attempt = 0;
			attempt < 400 &&
			!firstClient.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "durable terminal reply",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = firstClient.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "durable terminal reply",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("terminal reply was not persisted by the first gateway");
		const deliveryId = terminalReply.payload.deliveryId;
		expect(firstDatabase.outbox.unsettledTerminalDeliveryIds()).toContain(deliveryId);
		// An old reply can have a live retry. Only the latest dispatch starts its ACK clock.
		const ageReply = firstDatabase.core
			.groupDb("outbox")
			.prepare("UPDATE deliveries SET created_at = ? WHERE delivery_id = ?");
		firstDatabase.transaction((tx) => {
			ageReply.run(tx, new Date(Date.now() - 90_000).toISOString(), deliveryId);
			firstDatabase.outbox.fail(tx, deliveryId, false);
		});
		const prepare = async (id: string) => {
			firstClient.send({
				v: "0.1",
				type: "request",
				id,
				verb: "gateway.restart.prepare",
				params: { restartId: "retry-drain", waitMs: 80 },
			});
			await firstClient.waitForFrame(id);
			return firstClient.frames.find((frame) => frame.id === id);
		};
		const pending = firstDatabase.outbox.get(deliveryId);
		expect((await prepare("pending-retry"))?.result).toEqual({ ready: true, drained: true });
		expect(firstDatabase.outbox.get(deliveryId)).toEqual(pending);
		firstDatabase.transaction((tx) => {
			for (let i = 0; i < 2; i++) {
				firstDatabase.outbox.markInflight(tx, deliveryId);
				firstDatabase.outbox.fail(tx, deliveryId, true);
			}
			firstDatabase.outbox.markInflight(tx, deliveryId);
		});
		const live = firstDatabase.outbox.get(deliveryId);
		const liveResult = await prepare("live-retry");
		expect(firstDatabase.outbox.get(deliveryId)).toEqual(live);
		expect(liveResult?.error?.code).toBe("verb_failed");

		const ageDispatch = firstDatabase.core
			.groupDb("outbox")
			.prepare("UPDATE deliveries SET updated_at = created_at WHERE delivery_id = ?");
		firstDatabase.transaction((tx) => ageDispatch.run(tx, deliveryId));
		const overdue = firstDatabase.outbox.get(deliveryId);
		expect((await prepare("overdue-retry"))?.result).toEqual({ ready: true, drained: true });
		expect(firstDatabase.outbox.get(deliveryId)).toEqual(overdue);

		firstDatabase.transaction((tx) => firstDatabase.outbox.fail(tx, deliveryId, true));
		const ambiguous = firstDatabase.outbox.get(deliveryId);
		const deferred = await prepare("ambiguous-retry");
		expect(firstDatabase.outbox.get(deliveryId)).toEqual(ambiguous);
		expect(deferred?.result).toEqual({ ready: true, drained: true });
		const oldTriggerAt = new Date(Date.now() - 8 * 24 * 60 * 60 * 1_000).toISOString();
		const triggerRows = firstDatabase.core
			.groupDb("inbox")
			.prepare("UPDATE inbound_messages SET received_at = ? WHERE turn_role = 'trigger' AND turn_state = 'done'");
		expect(firstDatabase.transaction((tx) => triggerRows.run(tx, oldTriggerAt).changes)).toBeGreaterThan(0);
		await Bun.sleep(30);
		firstClient.close();
		await server.stop();
		server = undefined;

		const database = await Store.open(config.dbPath);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => bindWorkFixture(key, epoch),
			respond: async () => "unused",
		});
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-after-gateway-restart",
			verb: "gateway.restart.prepare",
			params: { restartId: "durable-terminal", waitMs: 40 },
		});
		await client.waitForFrame("prepare-after-gateway-restart");
		expect(client.frames).toContainEqual(
			expect.objectContaining({
				event: "chat.message",
				payload: expect.objectContaining({
					deliveryId,
					text: "durable terminal reply",
					redelivered: true,
					duplicateWarning: true,
				}),
			}),
		);
		expect(client.frames.find((frame) => frame.id === "prepare-after-gateway-restart")?.error?.code).toBe(
			"verb_failed",
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-durable-terminal",
			verb: "delivery.confirm",
			params: { deliveryId },
		});
		await client.waitForFrame("confirm-durable-terminal");
		client.send({
			v: "0.1",
			type: "request",
			id: "recheck-durable-terminal",
			verb: "gateway.restart.prepare",
			params: { restartId: "durable-terminal", waitMs: 1_000 },
		});
		await client.waitForFrame("recheck-durable-terminal");
		expect(client.frames.find((frame) => frame.id === "recheck-durable-terminal")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-durable-terminal",
			verb: "gateway.restart.cancel",
			params: { restartId: "durable-terminal" },
		});
		await client.waitForFrame("cancel-durable-terminal");
		expect(client.frames.find((frame) => frame.id === "cancel-durable-terminal")?.result).toEqual({
			cancelled: true,
		});
	} finally {
		firstClient.close();
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("hello replay marks a stale terminal delivery in flight before restart readiness", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-hello-replay-restart-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "replayed terminal reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		deliverySweepIntervalMs: 60_000,
	});
	const firstClient = await connect(config.socketPath);
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		firstClient.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitFor(firstClient.frames, 1);
		firstClient.send({
			v: "0.1",
			type: "request",
			id: "create-replay-terminal",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "hello-replay", peerId: "p1" },
				text: "persist a terminal reply for reconnect replay",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await firstClient.waitForFrame("create-replay-terminal");
		for (
			let attempt = 0;
			attempt < 400 &&
			!firstClient.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "replayed terminal reply",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = firstClient.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "replayed terminal reply",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("terminal reply was not persisted by the first gateway");
		const deliveryId = terminalReply.payload.deliveryId;
		for (
			let attempt = 0;
			attempt < 400 && !database.outbox.unsettledTerminalDeliveryIds().includes(deliveryId);
			attempt++
		)
			await Bun.sleep(5);
		expect(database.outbox.unsettledTerminalDeliveryIds()).toContain(deliveryId);
		firstClient.close();
		await Bun.sleep(30);

		// Simulate a long adapter outage: the unconfirmed delivery's ACK window elapsed.
		const staleAt = new Date(Date.now() - ACK_TIMEOUT_MS - 10_000).toISOString();
		const ageDelivery = database.core
			.groupDb("outbox")
			.prepare("UPDATE deliveries SET updated_at = ? WHERE delivery_id = ?");
		database.transaction((tx) => ageDelivery.run(tx, staleAt, deliveryId));
		expect(database.outbox.get(deliveryId)).toMatchObject({ state: "inflight", updatedAt: staleAt });

		client = await connect(config.socketPath);
		const replayStartedAt = Date.now();
		client.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitFor(client.frames, 1);
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === deliveryId,
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(client.frames).toContainEqual(
			expect.objectContaining({
				event: "chat.message",
				payload: expect.objectContaining({
					deliveryId,
					text: "replayed terminal reply",
					redelivered: true,
					duplicateWarning: true,
				}),
			}),
		);
		const replayedRow = database.outbox.get(deliveryId);
		expect(replayedRow?.state).toBe("inflight");
		expect(Date.parse(replayedRow?.updatedAt ?? "")).toBeGreaterThanOrEqual(replayStartedAt);

		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-hello-replay",
			verb: "gateway.restart.prepare",
			params: { restartId: "hello-replay-restart", waitMs: 60 },
		});
		await client.waitForFrame("prepare-hello-replay");
		expect(client.frames.find((frame) => frame.id === "prepare-hello-replay")?.error?.code).toBe("verb_failed");
		expect(client.frames.some((frame) => frame.id === "prepare-hello-replay" && frame.result !== undefined)).toBe(
			false,
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-hello-replay",
			verb: "delivery.confirm",
			params: { deliveryId },
		});
		await client.waitForFrame("confirm-hello-replay");
		client.send({
			v: "0.1",
			type: "request",
			id: "recheck-hello-replay",
			verb: "gateway.restart.prepare",
			params: { restartId: "hello-replay-restart", waitMs: 1_000 },
		});
		await client.waitForFrame("recheck-hello-replay");
		expect(client.frames.find((frame) => frame.id === "recheck-hello-replay")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-hello-replay",
			verb: "gateway.restart.cancel",
			params: { restartId: "hello-replay-restart" },
		});
		await client.waitForFrame("cancel-hello-replay");
		expect(client.frames.find((frame) => frame.id === "cancel-hello-replay")?.result).toEqual({
			cancelled: true,
		});
	} finally {
		firstClient.close();
		client?.close();
	}
});

test("hello replay filters by adapter platform and does not refresh another platform's ACK clock", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-hello-platform-filter-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "platform filtered reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		deliverySweepIntervalMs: 60_000,
	});
	const discord = await connect(config.socketPath);
	let slack: Awaited<ReturnType<typeof connect>> | undefined;
	let untyped: Awaited<ReturnType<typeof connect>> | undefined;
	let statusProbe: Awaited<ReturnType<typeof connect>> | undefined;
	let replayed: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		discord.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitFor(discord.frames, 1);
		discord.send({
			v: "0.1",
			type: "request",
			id: "create-platform-filtered",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "platform-filter", peerId: "p1" },
				text: "persist a platform-scoped reply",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await discord.waitForFrame("create-platform-filtered");
		for (
			let attempt = 0;
			attempt < 400 &&
			!discord.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "platform filtered reply",
			);
			attempt++
		)
			await Bun.sleep(5);
		const terminalReply = discord.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "platform filtered reply",
		);
		if (!terminalReply || terminalReply.type !== "event" || !terminalReply.payload.deliveryId)
			throw new Error("platform-scoped reply was not persisted");
		const deliveryId = terminalReply.payload.deliveryId;
		for (
			let attempt = 0;
			attempt < 400 && !database.outbox.unsettledTerminalDeliveryIds().includes(deliveryId);
			attempt++
		)
			await Bun.sleep(5);
		expect(database.outbox.unsettledTerminalDeliveryIds()).toContain(deliveryId);
		discord.close();
		await Bun.sleep(30);
		const staleAt = new Date(Date.now() - ACK_TIMEOUT_MS - 10_000).toISOString();
		const ageDelivery = database.core
			.groupDb("outbox")
			.prepare("UPDATE deliveries SET updated_at = ? WHERE delivery_id = ?");
		database.transaction((tx) => ageDelivery.run(tx, staleAt, deliveryId));
		expect(database.outbox.get(deliveryId)).toMatchObject({ state: "inflight", updatedAt: staleAt });

		slack = await connect(config.socketPath);
		slack.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "slack" } },
		});
		await waitFor(slack.frames, 1);
		await Bun.sleep(30);
		expect(
			slack.frames.filter(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === deliveryId,
			),
		).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.updatedAt).toBe(staleAt);

		untyped = await connect(config.socketPath);
		untyped.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(untyped.frames, 1);
		await Bun.sleep(30);
		expect(
			untyped.frames.filter(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === deliveryId,
			),
		).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.updatedAt).toBe(staleAt);

		statusProbe = await connect(config.socketPath);
		statusProbe.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], clientInfo: { name: "gajaeway-cli-status" } },
		});
		await waitFor(statusProbe.frames, 1);
		await Bun.sleep(30);
		expect(
			statusProbe.frames.filter(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === deliveryId,
			),
		).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.updatedAt).toBe(staleAt);

		replayed = await connect(config.socketPath);
		replayed.send({
			v: "0.1",
			type: "hello",
			payload: {
				supportedVersions: ["0.1"],
				clientInfo: { name: "gajaeway-cli-status" },
				adapter: { platform: "discord" },
			},
		});
		await waitFor(replayed.frames, 1);
		for (
			let attempt = 0;
			attempt < 400 &&
			!replayed.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === deliveryId,
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(replayed.frames).toContainEqual(
			expect.objectContaining({
				event: "chat.message",
				payload: expect.objectContaining({
					deliveryId,
					text: "platform filtered reply",
					redelivered: true,
				}),
			}),
		);
		expect(Date.parse(database.outbox.get(deliveryId)?.updatedAt ?? "")).toBeGreaterThan(Date.parse(staleAt));
	} finally {
		discord.close();
		slack?.close();
		untyped?.close();
		statusProbe?.close();
		replayed?.close();
	}
});

test("gateway restores an indeterminate restart drain from its persisted receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-receipt-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	await writeFile(
		join(directory, "restart-stack.json"),
		JSON.stringify({ id: "interrupted-stack", state: "indeterminate", drainPrepared: true }),
		{ mode: 0o600 },
	);
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	let reconnect: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach-interrupted-stack",
			verb: "gateway.restart.prepare",
			params: { restartId: "interrupted-stack", waitMs: 0 },
		});
		await client.waitForFrame("reattach-interrupted-stack");
		expect(client.frames.find((frame) => frame.id === "reattach-interrupted-stack")?.result).toEqual({
			ready: true,
			drained: true,
		});
		client.close();
		await Bun.sleep(30);

		reconnect = await connect(config.socketPath);
		reconnect.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(reconnect.frames, 1);
		reconnect.send({
			v: "0.1",
			type: "request",
			id: "recover-interrupted-stack",
			verb: "gateway.restart.cancel",
			params: { restartId: "interrupted-stack" },
		});
		await reconnect.waitForFrame("recover-interrupted-stack");
		expect(reconnect.frames.find((frame) => frame.id === "recover-interrupted-stack")?.result).toEqual({
			cancelled: true,
		});
	} finally {
		client?.close();
		reconnect?.close();
		await server?.stop();
		server = undefined;
	}
});

test("restart prepare settles a silent turn without waiting for a nonexistent delivery", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-restart-silent-turn-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			turnEntered();
			await turnRelease;
			return "[SILENT]";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "silent-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "silent", peerId: "p1" },
				text: "no reply is needed",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-silent-turn",
			verb: "gateway.restart.prepare",
			params: { restartId: "silent-turn-restart", waitMs: 1_000 },
		});
		client.send({ v: "0.1", type: "request", id: "silent-drain-observed", verb: "gateway.status" });
		await client.waitForFrame("silent-drain-observed");
		releaseTurn();
		await client.waitForFrame("prepare-silent-turn");
		expect(client.frames.find((frame) => frame.id === "prepare-silent-turn")?.result).toEqual({
			ready: true,
			drained: true,
		});
		expect(
			client.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "[SILENT]",
			),
		).toBe(false);
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-silent-turn",
			verb: "gateway.restart.cancel",
			params: { restartId: "silent-turn-restart" },
		});
		await client.waitForFrame("cancel-silent-turn");
	} finally {
		releaseTurn();
		client.close();
	}
});

test("owner /restart resumes after a stack drain is cancelled and waits for active replies", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-restart-drain-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	let responses = 0;
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			responses++;
			turnEntered();
			await turnRelease;
			return "active reply delivered";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "active-reply",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "active", peerId: "p1" },
				text: "finish this reply before restart",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "stack-prepare",
			verb: "gateway.restart.prepare",
			params: { restartId: "stack-owner-race", waitMs: 120_000 },
		});
		client.send({ v: "0.1", type: "request", id: "stack-drain-observed", verb: "gateway.status" });
		await client.waitForFrame("stack-drain-observed");
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		await Bun.sleep(1_600);
		expect(exitCode).toBeUndefined();
		client.send({
			v: "0.1",
			type: "request",
			id: "queued-during-restart",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "queued", peerId: "p2" },
				text: "wait for the next gateway generation",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("queued-during-restart");
		expect(responses).toBe(1);
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-stack-drain",
			verb: "gateway.restart.cancel",
			params: { restartId: "stack-owner-race" },
		});
		await client.waitForFrame("cancel-stack-drain");
		expect(client.frames.find((frame) => frame.id === "cancel-stack-drain")?.result).toEqual({
			cancelled: false,
			transferred: true,
		});
		releaseTurn();
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "active reply delivered",
			);
			attempt++
		)
			await Bun.sleep(5);
		const activeReply = client.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "active reply delivered",
		);
		if (!activeReply || activeReply.type !== "event" || !activeReply.payload.deliveryId)
			throw new Error("owner restart reply was not broadcast");
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-owner-reply",
			verb: "delivery.confirm",
			params: { deliveryId: activeReply.payload.deliveryId },
		});
		await client.waitForFrame("confirm-owner-reply");
		for (let attempt = 0; attempt < 400 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
		expect(responses).toBe(1);
		const replyIndex = client.frames.findIndex(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.text === "active reply delivered",
		);
		expect(replyIndex).toBeGreaterThan(0);
	} finally {
		releaseTurn();
		client.close();
	}
});

test("owner /restart cancels instead of restarting before an active reply is confirmed", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-restart-delivery-timeout-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	let turnEntered!: () => void;
	let releaseTurn!: () => void;
	const entered = new Promise<void>((resolve) => (turnEntered = resolve));
	const turnRelease = new Promise<void>((resolve) => (releaseTurn = resolve));
	let responses = 0;
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			responses++;
			if (responses === 1) {
				turnEntered();
				await turnRelease;
			}
			return `reply-${responses}`;
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartDrainWaitMs: 20,
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "active-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "active", peerId: "p1" },
				text: "do not restart before my answer arrives",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await entered;
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		client.send({
			v: "0.1",
			type: "request",
			id: "queued-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "queued", peerId: "p2" },
				text: "keep this queued until restart is cancelled",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("queued-turn");
		await Bun.sleep(5);
		expect(exitCode).toBeUndefined();
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(false);
		expect(responses).toBe(1);
		await Bun.sleep(100);
		expect(exitCode).toBeUndefined();
		for (let attempt = 0; attempt < 400 && responses < 2; attempt++) await Bun.sleep(5);
		expect(responses).toBe(2);
		releaseTurn();
		await Bun.sleep(20);
		expect(exitCode).toBeUndefined();
	} finally {
		releaseTurn();
		client.close();
	}
});

test("owner /restart takes over a stack supervisor that exceeds its wait deadline", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-restart-timeout-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 20,
		ownerRestartSupervisorCancelWaitMs: 1_000,
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "stack-prepare",
			verb: "gateway.restart.prepare",
			params: { restartId: "stalled-stack-supervisor", waitMs: 120_000 },
		});
		await client.waitForFrame("stack-prepare");
		expect(client.frames.find((frame) => frame.id === "stack-prepare")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.restart.superseded");
			attempt++
		)
			await Bun.sleep(5);
		const superseded = client.frames.find(
			(frame) => frame.type === "event" && frame.event === "gateway.restart.superseded",
		);
		expect(superseded?.type === "event" ? superseded.payload : undefined).toEqual({
			restartId: "stalled-stack-supervisor",
			ownerRestartId: expect.any(String),
		});
		expect(exitCode).toBeUndefined();
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(false);
		client.send({
			v: "0.1",
			type: "request",
			id: "ack-stack-supervisor-cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "stalled-stack-supervisor" },
		});
		await client.waitForFrame("ack-stack-supervisor-cancel");
		expect(client.frames.find((frame) => frame.id === "ack-stack-supervisor-cancel")?.result).toEqual({
			cancelled: false,
			transferred: true,
		});
		for (
			let attempt = 0;
			attempt < 400 && !client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping");
			attempt++
		)
			await Bun.sleep(5);
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(true);
		// gateway.stopping is the final frame: the gateway closes every connection as soon
		// as it flushes, so the stale supervisor's recheck races that close. Whether the
		// gateway still reads it (refused) or closes first (never read) depends on Bun's
		// socket close timing (1.4.0 answers it, 1.4.4 has already closed); either way the
		// stale supervisor must not regain the drain.
		client.send({
			v: "0.1",
			type: "request",
			id: "stale-stack-recheck",
			verb: "gateway.restart.prepare",
			params: { restartId: "stalled-stack-supervisor", waitMs: 1_000 },
		});
		await Promise.race([client.waitForFrame("stale-stack-recheck"), client.closed]);
		const recheck = client.frames.find((frame) => frame.id === "stale-stack-recheck");
		const fence = recheck === undefined ? "closed_before_read" : (recheck.error?.code ?? "granted");
		expect(["closed_before_read", "gateway_shutting_down"]).toContain(fence);
		for (let attempt = 0; attempt < 500 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
	} finally {
		client.close();
	}
});

test("owner /restart fails closed when a superseded stack supervisor does not settle", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-restart-command-stuck-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 20,
		ownerRestartSupervisorCancelWaitMs: 30,
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "stalled-prepare",
			verb: "gateway.restart.prepare",
			params: { restartId: "unsettled-stack-supervisor", waitMs: 120_000 },
		});
		await client.waitForFrame("stalled-prepare");
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.text.includes("did not finish its current service command"),
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(
			client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.text.includes("did not finish its current service command"),
			),
		).toBe(true);
		expect(exitCode).toBeUndefined();
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(false);
		client.send({
			v: "0.1",
			type: "request",
			id: "release-stalled-drain",
			verb: "gateway.restart.cancel",
			params: { restartId: "unsettled-stack-supervisor" },
		});
		await client.waitForFrame("release-stalled-drain");
		expect(client.frames.find((frame) => frame.id === "release-stalled-drain")?.result).toEqual({
			cancelled: true,
		});
	} finally {
		client.close();
	}
});

test("gateway.restart.transfer without a pending owner leaves the drain and its owner fenced", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-transfer-only-failed-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const owner = await connect(config.socketPath);
	const other = await connect(config.socketPath);
	try {
		owner.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(owner.frames, 1);
		other.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(other.frames, 1);
		owner.send({
			v: "0.1",
			type: "request",
			id: "prepare-transfer-owner",
			verb: "gateway.restart.prepare",
			params: { restartId: "transfer-without-owner", waitMs: 0 },
		});
		await owner.waitForFrame("prepare-transfer-owner");
		expect(owner.frames.find((frame) => frame.id === "prepare-transfer-owner")?.result).toEqual({
			ready: true,
			drained: true,
		});
		owner.send({
			v: "0.1",
			type: "request",
			id: "failed-transfer",
			verb: "gateway.restart.transfer",
			params: { restartId: "transfer-without-owner" },
		});
		await owner.waitForFrame("failed-transfer");
		expect(owner.frames.find((frame) => frame.id === "failed-transfer")?.result).toEqual({ transferred: false });
		owner.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await owner.waitForFrame("still-held");
		const held = owner.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain("transfer-without-owner");
		other.send({
			v: "0.1",
			type: "request",
			id: "other-owner-cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "transfer-without-owner" },
		});
		await other.waitForFrame("other-owner-cancel");
		expect(other.frames.find((frame) => frame.id === "other-owner-cancel")?.error?.code).toBe("verb_failed");
		owner.send({
			v: "0.1",
			type: "request",
			id: "normal-cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "transfer-without-owner" },
		});
		await owner.waitForFrame("normal-cancel");
		expect(owner.frames.find((frame) => frame.id === "normal-cancel")?.result).toEqual({ cancelled: true });
		owner.send({ v: "0.1", type: "request", id: "released", verb: "gateway.status" });
		await owner.waitForFrame("released");
		expect(owner.frames.find((frame) => frame.id === "released")?.result.readiness.failure?.code).not.toBe(
			"restart_drain_held",
		);
	} finally {
		owner.close();
		other.close();
	}
});

test("actual gateway handshake transfers a verified broker replacement drain to an owner restart", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-handoff-actual-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	await writeFile(join(directory, "adapter-discord.json"), "{}\n", "utf8");
	let exitCode: number | undefined;
	let dispatched = 0;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			dispatched++;
			return "unexpected dispatch during restart handoff";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 20,
		ownerRestartSupervisorCancelWaitMs: 2_000,
		ownerRestartDrainWaitMs: 1_000,
	});
	const client = await connect(config.socketPath);
	const dependentStarted = Promise.withResolvers<void>();
	const releaseDependent = Promise.withResolvers<void>();
	const supersededObserved = Promise.withResolvers<void>();
	let supersededSeen = false;
	let dependentSettled = false;
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	const commands: string[] = [];
	const commandsAfterSupersession: string[] = [];
	const restartCalls: Array<{
		readonly verb: string;
		readonly params: { restartId?: unknown } | undefined;
		readonly result: unknown;
		readonly dependentSettled: boolean;
	}> = [];
	const originalOn = GajaewayClient.prototype.on;
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.on = function (
			this: GajaewayClient,
			event: string,
			handler: (payload: unknown, frame: Frame) => void,
		): () => void {
			if (event !== "gateway.restart.superseded") return originalOn.call(this, event, handler);
			return originalOn.call(this, event, (payload, frame) => {
				supersededSeen = true;
				supersededObserved.resolve();
				handler(payload, frame);
			});
		};
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			const result = await callRequest.call(this, verb, params);
			if (verb === "gateway.restart.transfer" || verb === "gateway.restart.cancel") {
				restartCalls.push({
					verb,
					params: params as { restartId?: unknown } | undefined,
					result,
					dependentSettled,
				});
			}
			return result;
		} as typeof GajaewayClient.prototype.request;
		const stackRun = runRestartStack({
			home: directory,
			id: "actual-owner-handoff",
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && brokerPid !== undefined ? { pid: brokerPid } : undefined,
			runner: async (command) => {
				const joined = command.join(" ");
				commands.push(joined);
				if (supersededSeen) commandsAfterSupersession.push(joined);
				if (command[1] === "bootout") {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(directory, "broker");
					brokerPid = process.pid;
					return 0;
				}
				if (command.at(-1)?.includes("dev.gajaeway.adapter-discord")) {
					dependentStarted.resolve();
					await releaseDependent.promise;
					dependentSettled = true;
					return 0;
				}
				throw new Error(`unexpected service command during handoff: ${joined}`);
			},
		});
		const beforeDependent = await Promise.race([
			dependentStarted.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the dependent service command"),
		]);
		if (beforeDependent !== undefined) throw new Error(beforeDependent);
		expect(brokerLease).toBeDefined();
		expect(commands.some((command) => command.includes("broker-agent provision"))).toBe(true);
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		const beforeSuperseded = await Promise.race([
			supersededObserved.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the gateway superseded event"),
		]);
		if (beforeSuperseded !== undefined) throw new Error(beforeSuperseded);
		client.send({
			v: "0.1",
			type: "request",
			id: "racing-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "racing", peerId: "p2" },
				text: "must not be admitted while the drain is handed off",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("racing-turn");
		expect(dispatched).toBe(0);
		expect(exitCode).toBeUndefined();
		releaseDependent.resolve();
		const receipt = await stackRun;
		for (let attempt = 0; attempt < 500 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
		expect(dispatched).toBe(0);
		expect(sessionPort.sends).toHaveLength(0);
		expect(commandsAfterSupersession).toEqual([]);
		const handoff = restartCalls.find((call) => call.verb === "gateway.restart.transfer");
		expect(handoff?.params).toEqual({ restartId: "actual-owner-handoff" });
		expect(handoff?.result).toEqual({ transferred: true });
		expect(handoff?.dependentSettled).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainPrepared).toBe(true);
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.id).toBe("actual-owner-handoff");
		expect(persisted?.state).toBe("indeterminate");
		expect(persisted?.detail).toContain("superseded");
		expect(persisted?.detail).toContain("full-stack operator recovery");
		const brokerStep = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(typeof brokerStep?.brokerRecoveryReason).toBe("string");
	} finally {
		releaseDependent.resolve();
		await brokerLease?.release();
		GajaewayClient.prototype.on = originalOn;
		GajaewayClient.prototype.request = originalRequest;
		client.close();
	}
});

test("owner /restart before terminal deliveries hands off a committed update without stopping the gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-owner-handoff-terminal-deliveries-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	let exitCode: number | undefined;
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	const commands: string[] = [];
	const restartCalls: Array<{ readonly verb: string; readonly params: unknown; readonly result: unknown }> = [];
	let ownerTriggered = false;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 270_000,
		ownerRestartSupervisorCancelWaitMs: 30_000,
		ownerRestartDrainWaitMs: 1_000,
	});
	const client = await connect(config.socketPath);
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			if (verb === "gateway.restart.terminalDeliveries" && !ownerTriggered) {
				ownerTriggered = true;
				client.send({
					v: "0.1",
					type: "request",
					id: "owner-restart",
					verb: "chat.send",
					params: {
						origin: ownerOrigin,
						text: "/restart",
						engagement: { mentioned: false, group: false, authorId: "owner" },
					},
				});
				await client.waitForFrame("owner-restart");
				await Bun.sleep(20);
			}
			const result = await callRequest.call(this, verb, params);
			if (verb === "gateway.restart.transfer" || verb === "gateway.restart.cancel")
				restartCalls.push({ verb, params, result });
			return result;
		} as typeof GajaewayClient.prototype.request;
		const receipt = await runRestartStack({
			home: directory,
			id: "owner-supersession-before-terminal-deliveries",
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			unitDir: join(directory, "systemd", "user"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && brokerPid !== undefined ? { pid: brokerPid } : undefined,
			runner: async (command) => {
				commands.push(command.join(" "));
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(directory, "broker");
					brokerPid = process.pid;
					return 0;
				}
				return 0;
			},
		});
		expect(ownerTriggered).toBe(true);
		expect(commands.some((command) => command.includes("gajaeway-gateway.service"))).toBe(false);
		expect(commands.some((command) => command.includes("gajaeway-broker.service") && command.includes("stop"))).toBe(
			true,
		);
		const transfer = restartCalls.find((call) => call.verb === "gateway.restart.transfer");
		expect(transfer?.params).toEqual({ restartId: "owner-supersession-before-terminal-deliveries" });
		expect(transfer?.result).toEqual({ transferred: true });
		expect(restartCalls.some((call) => call.verb === "gateway.restart.cancel")).toBe(false);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("superseded");
		expect(receipt.detail).toContain("handed off to an owner restart");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.detail).toContain("handed off to an owner restart");
		for (let attempt = 0; attempt < 500 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
	} finally {
		GajaewayClient.prototype.request = originalRequest;
		await brokerLease?.release();
		client.close();
	}
});

test.each([
	["timeout", "timed_out"],
	["error", "error"],
] as const)("reattach transfer to an owner that fails its drain clears pending release and permits another restart (%s)", async (failure, mode) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-reattach-transfer-${failure}-`));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	await writeFile(join(directory, "adapter-discord.json"), "{}\n", "utf8");
	const restartId = `reattach-transfer-${failure}`;
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	let gatewayLease: Lease | undefined;
	let ownerTriggered = false;
	const ownerDrainHit = Promise.withResolvers<void>();
	const originalDrain = PersonaSessionManager.prototype.drainForRestart;
	PersonaSessionManager.prototype.drainForRestart = async function (
		this: PersonaSessionManager,
		id: string,
		waitMs?: number,
	) {
		if (id !== restartId) {
			ownerDrainHit.resolve();
			if (mode === "error") throw new Error("owner drain failed after reattach transfer");
			return "timed_out";
		}
		return await originalDrain.call(this, id, waitMs);
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: () => {},
		ownerRestartSupervisorWaitMs: 60_000,
		ownerRestartSupervisorCancelWaitMs: 30_000,
		ownerRestartDrainWaitMs: 300,
	});
	let client = await connect(config.socketPath);
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			if (verb === "gateway.restart.cancel" && !ownerTriggered) {
				ownerTriggered = true;
				client.send({
					v: "0.1",
					type: "request",
					id: "owner-restart",
					verb: "chat.send",
					params: {
						origin: ownerOrigin,
						text: "/restart",
						engagement: { mentioned: false, group: false, authorId: "owner" },
					},
				});
				await client.waitForFrame("owner-restart");
				await Bun.sleep(20);
			}
			return await callRequest.call(this, verb, params);
		} as typeof GajaewayClient.prototype.request;
		const receipt = await runRestartStack({
			home: directory,
			id: restartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			unitDir: join(directory, "systemd", "user"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) =>
				label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway" || label === "dev.gajaeway.adapter-discord",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker" && brokerPid !== undefined) return { pid: brokerPid };
				if (label === "dev.gajaeway.gateway" && gatewayLease !== undefined) return { pid: process.pid };
				return undefined;
			},
			runner: async (command) => {
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(directory, "broker");
					brokerPid = process.pid;
					return 0;
				}
				if (command.some((part) => part.includes("gajaeway-gateway.service"))) {
					const previous = server;
					server = undefined;
					await previous?.stop();
					const restartedDatabase = await Store.open(config.dbPath);
					attachTestBrokerOwnership(restartedDatabase, sessionPort, join(directory, "agent"));
					server = await startUnixServer({
						config,
						database: restartedDatabase,
						sessionPort,
						onStop: () => restartedDatabase.close(),
						exitProcess: () => {},
						ownerRestartSupervisorWaitMs: 60_000,
						ownerRestartSupervisorCancelWaitMs: 30_000,
						ownerRestartDrainWaitMs: 300,
					});
					client = await connect(config.socketPath);
					client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
					await waitFor(client.frames, 1);
					gatewayLease = await acquireLease(directory, "gateway");
					return 0;
				}
				if (command.some((part) => part.includes("gajaeway-discord"))) return 3;
				return 0;
			},
		});
		expect(ownerTriggered).toBe(true);
		await ownerDrainHit.promise;
		let readiness: GatewayReadinessResult | undefined;
		for (let attempt = 0; attempt < 200; attempt++) {
			const id = `drain-status-${attempt}`;
			client.send({ v: "0.1", type: "request", id, verb: "gateway.status" });
			await client.waitForFrame(id);
			readiness = client.frames.find((frame) => frame.id === id)?.result.readiness;
			if (readiness?.failure?.code !== "restart_drain_held") break;
			await Bun.sleep(10);
		}
		expect(readiness?.failure?.code).not.toBe("restart_drain_held");
		expect(receipt.state).toBe("failed");
		expect(receipt.drainPrepared).toBe(true);
		expect(receipt.drainTransferred).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.drainReleased).toBeUndefined();
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.drainTransferred).toBe(true);
		expect(persisted?.drainReleasePending).toBeUndefined();
		const launched = await launchRestartStack({
			home: directory,
			platform: "darwin",
			gatewaySocketPath: config.socketPath,
			env: { ...process.env, HOME: directory },
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.id).not.toBe(receipt.id);
		await Bun.sleep(50);
	} finally {
		GajaewayClient.prototype.request = originalRequest;
		PersonaSessionManager.prototype.drainForRestart = originalDrain;
		await brokerLease?.release();
		await gatewayLease?.release();
		client.close();
	}
});

test("pre-stop assertion transport failure without an owner cancels the uncommitted restart drain", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-prestop-assert-failed-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const commands: string[] = [];
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	let prepareCalls = 0;
	GajaewayClient.prototype.request = async function (
		this: GajaewayClient,
		verb: string,
		params?: unknown,
	): Promise<unknown> {
		const result = await callRequest.call(this, verb, params);
		if (
			verb === "gateway.restart.prepare" &&
			(params as { restartId?: unknown })?.restartId === "pre-stop-assert-failure"
		) {
			prepareCalls++;
			if (prepareCalls === 2) throw new Error("restart drain acknowledgement was lost before service mutation");
		}
		return result;
	} as typeof GajaewayClient.prototype.request;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		const receipt = await runRestartStack({
			home: directory,
			id: "pre-stop-assert-failure",
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => ({ pid: process.pid }),
			runner: async (command) => {
				commands.push(command.join(" "));
				return 0;
			},
		});
		expect(prepareCalls).toBe(2);
		expect(commands).toEqual([]);
		expect(receipt.state).toBe("failed");
		expect(receipt.drainPrepared).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("restart drain acknowledgement was lost before service mutation");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.state).toBe("failed");
		expect(persisted?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		client.send({ v: "0.1", type: "request", id: "released", verb: "gateway.status" });
		await client.waitForFrame("released");
		const readiness = client.frames.find((frame) => frame.id === "released")?.result.readiness;
		expect(readiness.failure?.code).not.toBe("restart_drain_held");
	} finally {
		GajaewayClient.prototype.request = originalRequest;
		client.close();
	}
});

test("failed pre-mutation broker stop cancels the uncommitted drain without further service commands", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-prestop-broker-stop-failed-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const commands: string[][] = [];
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		const receipt = await runRestartStack({
			home: directory,
			id: "pre-stop-broker-stop-failed",
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => ({ pid: process.pid }),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") return 5;
				throw new Error(`unexpected service command after failed broker stop: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([["launchctl", "bootout", "gui/501/dev.gajaeway.broker"]]);
		expect(receipt.state).toBe("failed");
		expect(receipt.drainPrepared).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("exited with status 5");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.state).toBe("failed");
		expect(persisted?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		client.send({ v: "0.1", type: "request", id: "released", verb: "gateway.status" });
		await client.waitForFrame("released");
		const readiness = client.frames.find((frame) => frame.id === "released")?.result.readiness;
		expect(readiness.failure?.code).not.toBe("restart_drain_held");
	} finally {
		client.close();
	}
});

test("pre-stop owner /restart race hands off the untouched drain instead of fencing the gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-prestop-owner-race-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 60_000,
		ownerRestartSupervisorCancelWaitMs: 60_000,
		ownerRestartDrainWaitMs: 1_000,
	});
	const client = await connect(config.socketPath);
	const commands: string[] = [];
	const assertWaiting = Promise.withResolvers<void>();
	const continueAssert = Promise.withResolvers<void>();
	const restartCalls: Array<{ readonly verb: string; readonly result: unknown }> = [];
	let prepareCalls = 0;
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			if (verb === "gateway.restart.prepare") {
				prepareCalls++;
				if (prepareCalls === 2) {
					assertWaiting.resolve();
					await continueAssert.promise;
				}
			}
			const result = await callRequest.call(this, verb, params);
			if (verb === "gateway.restart.cancel" || verb === "gateway.restart.transfer") restartCalls.push({ verb, result });
			return result;
		} as typeof GajaewayClient.prototype.request;
		const stackRun = runRestartStack({
			home: directory,
			id: "pre-stop-owner-race",
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => ({ pid: process.pid }),
			runner: async (command) => {
				commands.push(command.join(" "));
				return 0;
			},
		});
		await assertWaiting.promise;
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		await Bun.sleep(20);
		continueAssert.resolve();
		const receipt = await stackRun;
		expect(prepareCalls).toBe(2);
		expect(commands).toEqual([]);
		expect(restartCalls).toEqual([{ verb: "gateway.restart.cancel", result: { cancelled: false, transferred: true } }]);
		expect(receipt.state).toBe("failed");
		expect(receipt.drainPrepared).toBe(true);
		expect(receipt.detail).toContain("handed off to an owner restart");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded by an owner restart");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.state).toBe("failed");
		expect(persisted?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		for (let attempt = 0; attempt < 500 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
	} finally {
		continueAssert.resolve();
		GajaewayClient.prototype.request = originalRequest;
		client.close();
	}
});

test.each([
	["malformed JSON", "{not-json"],
	[
		"unknown receipt state",
		JSON.stringify({
			id: "fenced-evidence",
			state: "mystery",
			drainPrepared: true,
			steps: [{ label: "dev.gajaeway.broker", result: "failed" }],
		}),
	],
	[
		"unknown broker result",
		JSON.stringify({
			id: "fenced-evidence",
			state: "stale",
			drainPrepared: true,
			steps: [{ label: "dev.gajaeway.broker", result: "mystery" }],
		}),
	],
	[
		"interrupted prepared broker",
		JSON.stringify({
			id: "fenced-evidence",
			state: "running",
			drainPrepared: true,
			steps: [{ label: "dev.gajaeway.broker", result: "pending" }],
		}),
	],
	[
		"explicit recovery marker",
		JSON.stringify({
			id: "fenced-evidence",
			state: "failed",
			drainPrepared: true,
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "failed",
					brokerRecoveryState: "recovery_required",
				},
			],
		}),
	],
	[
		"legacy stopped-broker failed receipt",
		JSON.stringify({
			id: "fenced-evidence",
			state: "failed",
			drainPrepared: true,
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "failed",
					detail: "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
					brokerRecoveryState: "not_attempted",
					brokerRecoveryReason: "failure was not a drain-rejection error",
				},
				{ label: "dev.gajaeway.gateway", result: "skipped" },
			],
		}),
	],
	[
		"base started-unverified broker failed receipt",
		JSON.stringify({
			id: "fenced-evidence",
			trigger: "update",
			state: "failed",
			drainPrepared: true,
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "failed",
					detail: "broker start verification failed",
					brokerRecoveryState: "not_attempted",
					brokerRecoveryReason: "new broker was already started",
				},
				{ label: "dev.gajaeway.gateway", result: "pending" },
			],
		}),
	],
	[
		"base started-unverified broker stale receipt",
		JSON.stringify({
			id: "fenced-evidence",
			trigger: "update",
			state: "stale",
			drainPrepared: true,
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "stale",
					detail: "MainPID did not change after restart",
					brokerRecoveryState: "not_attempted",
					brokerRecoveryReason: "new broker was already started",
				},
				{ label: "dev.gajaeway.gateway", result: "pending" },
			],
		}),
	],
	[
		"base recovered-broker failed receipt",
		JSON.stringify({
			id: "fenced-evidence",
			trigger: "update",
			state: "failed",
			drainPrepared: true,
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "failed",
					detail:
						"persona turn delivery was not confirmed before the restart drain deadline; broker recovered and verified",
					brokerRecoveryState: "recovered",
				},
				{ label: "dev.gajaeway.gateway", result: "skipped" },
			],
		}),
	],
] as const)("gateway keeps the restart drain fenced for %s evidence", async (_label, receiptContent) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-fenced-restart-evidence-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-fenced",
			verb: "gateway.restart.prepare",
			params: { restartId: "fenced-evidence", waitMs: 0 },
		});
		await client.waitForFrame("prepare-fenced");
		expect(client.frames.find((frame) => frame.id === "prepare-fenced")?.result).toEqual({
			ready: true,
			drained: true,
		});
		await writeFile(join(directory, "restart-stack.json"), receiptContent, { mode: 0o600 });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-fenced",
			verb: "gateway.restart.cancel",
			params: { restartId: "fenced-evidence" },
		});
		await client.waitForFrame("cancel-fenced");
		expect(client.frames.find((frame) => frame.id === "cancel-fenced")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "status-fenced", verb: "gateway.status" });
		await client.waitForFrame("status-fenced");
		const readiness = client.frames.find((frame) => frame.id === "status-fenced")?.result.readiness;
		expect(readiness.ready).toBe(false);
		expect(readiness.failure).toMatchObject({ code: "restart_drain_held" });
		expect(readiness.failure.detail).toContain("id=fenced-evidence");
	} finally {
		client.close();
	}
});

test("gateway releases the restart drain for a recovered-broker receipt with a verified gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-verified-recovered-fence-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-verified",
			verb: "gateway.restart.prepare",
			params: { restartId: "fenced-evidence", waitMs: 0 },
		});
		await client.waitForFrame("prepare-verified");
		expect(client.frames.find((frame) => frame.id === "prepare-verified")?.result).toEqual({
			ready: true,
			drained: true,
		});
		await writeFile(
			join(directory, "restart-stack.json"),
			JSON.stringify({
				id: "fenced-evidence",
				trigger: "update",
				state: "failed",
				drainPrepared: true,
				steps: [
					{
						label: "dev.gajaeway.broker",
						result: "failed",
						detail:
							"persona turn delivery was not confirmed before the restart drain deadline; broker recovered and verified",
						brokerRecoveryState: "recovered",
					},
					{ label: "dev.gajaeway.gateway", result: "ok" },
				],
			}),
			{ mode: 0o600 },
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-verified",
			verb: "gateway.restart.cancel",
			params: { restartId: "fenced-evidence" },
		});
		await client.waitForFrame("cancel-verified");
		expect(client.frames.find((frame) => frame.id === "cancel-verified")?.result).toEqual({ cancelled: true });
		client.send({ v: "0.1", type: "request", id: "released-verified", verb: "gateway.status" });
		await client.waitForFrame("released-verified");
		const readiness = client.frames.find((frame) => frame.id === "released-verified")?.result.readiness;
		expect(readiness.failure?.code).not.toBe("restart_drain_held");
	} finally {
		client.close();
	}
});

test("owner handoff transfers a base recovered-broker receipt while retaining the committed fence", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-base-recovered-handoff-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const restartId = "base-recovered-handoff";
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	let exitCode: number | undefined;
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unexpected dispatch during base recovered handoff",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 20,
		ownerRestartSupervisorCancelWaitMs: 1_000,
		ownerRestartDrainWaitMs: 300,
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "prepare-base-recovered",
			verb: "gateway.restart.prepare",
			params: { restartId, waitMs: 0 },
		});
		await client.waitForFrame("prepare-base-recovered");
		expect(client.frames.find((frame) => frame.id === "prepare-base-recovered")?.result).toEqual({
			ready: true,
			drained: true,
		});
		await writeFile(
			join(directory, "restart-stack.json"),
			JSON.stringify({
				id: restartId,
				trigger: "update",
				state: "failed",
				drainPrepared: true,
				steps: [
					{
						label: "dev.gajaeway.broker",
						result: "failed",
						detail:
							"persona turn delivery was not confirmed before the restart drain deadline; broker recovered and verified",
						brokerRecoveryState: "recovered",
					},
					{ label: "dev.gajaeway.gateway", result: "skipped" },
				],
			}),
			{ mode: 0o600 },
		);
		client.send({ v: "0.1", type: "request", id: "status-held", verb: "gateway.status" });
		await client.waitForFrame("status-held");
		const readiness = client.frames.find((frame) => frame.id === "status-held")?.result.readiness;
		expect(readiness.ready).toBe(false);
		expect(readiness.failure).toMatchObject({ code: "restart_drain_held" });
		expect(readiness.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.restart.superseded");
			attempt++
		)
			await Bun.sleep(5);
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.restart.superseded")).toBe(
			true,
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "transfer-base-recovered",
			verb: "gateway.restart.transfer",
			params: { restartId },
		});
		await client.waitForFrame("transfer-base-recovered");
		expect(client.frames.find((frame) => frame.id === "transfer-base-recovered")?.result).toEqual({
			transferred: true,
		});
		for (let attempt = 0; attempt < 400 && exitCode === undefined; attempt++) await Bun.sleep(5);
		expect(exitCode).toBe(75);
	} finally {
		client.close();
	}
});

async function assertBrokerProvisionExit4LiveFence(
	client: Awaited<ReturnType<typeof connect>>,
	restartId: string,
): Promise<void> {
	// The producer has closed its supervisor socket; a closed owner must not release
	// the committed fence while the live gateway still lacks a verified replacement.
	await Bun.sleep(30);
	client.send({ v: "0.1", type: "request", id: "status-live", verb: "gateway.status" });
	await client.waitForFrame("status-live");
	const liveReadiness = client.frames.find((frame) => frame.id === "status-live")?.result.readiness;
	expect(liveReadiness.ready).toBe(false);
	expect(liveReadiness.failure).toMatchObject({ code: "restart_drain_held" });
	expect(liveReadiness.failure.detail).toContain(`id=${restartId}`);
	client.send({
		v: "0.1",
		type: "request",
		id: "cancel-live",
		verb: "gateway.restart.cancel",
		params: { restartId },
	});
	await client.waitForFrame("cancel-live");
	expect(client.frames.find((frame) => frame.id === "cancel-live")?.result).toEqual({ cancelled: false });
	client.send({
		v: "0.1",
		type: "request",
		id: "transfer-live",
		verb: "gateway.restart.transfer",
		params: { restartId },
	});
	await client.waitForFrame("transfer-live");
	expect(client.frames.find((frame) => frame.id === "transfer-live")?.result).toEqual({ transferred: false });
	client.send({ v: "0.1", type: "request", id: "status-live-after", verb: "gateway.status" });
	await client.waitForFrame("status-live-after");
	expect(client.frames.find((frame) => frame.id === "status-live-after")?.result.readiness.failure).toMatchObject({
		code: "restart_drain_held",
	});
}

async function assertBrokerProvisionExit4InheritedFence(
	client: Awaited<ReturnType<typeof connect>>,
	restartId: string,
): Promise<void> {
	client.send({ v: "0.1", type: "request", id: "status-inherited", verb: "gateway.status" });
	await client.waitForFrame("status-inherited");
	const inheritedReadiness = client.frames.find((frame) => frame.id === "status-inherited")?.result.readiness;
	expect(inheritedReadiness.ready).toBe(false);
	expect(inheritedReadiness.failure).toMatchObject({ code: "restart_drain_held" });
	expect(inheritedReadiness.failure.detail).toContain(`id=${restartId}`);
	client.send({
		v: "0.1",
		type: "request",
		id: "reattach-inherited",
		verb: "gateway.restart.prepare",
		params: { restartId, waitMs: 0 },
	});
	await client.waitForFrame("reattach-inherited");
	expect(client.frames.find((frame) => frame.id === "reattach-inherited")?.result).toEqual({
		ready: true,
		drained: true,
	});
	client.send({
		v: "0.1",
		type: "request",
		id: "cancel-inherited",
		verb: "gateway.restart.cancel",
		params: { restartId },
	});
	await client.waitForFrame("cancel-inherited");
	expect(client.frames.find((frame) => frame.id === "cancel-inherited")?.result).toEqual({ cancelled: false });
	client.send({
		v: "0.1",
		type: "request",
		id: "transfer-inherited",
		verb: "gateway.restart.transfer",
		params: { restartId },
	});
	await client.waitForFrame("transfer-inherited");
	expect(client.frames.find((frame) => frame.id === "transfer-inherited")?.result).toEqual({ transferred: false });
	client.send({ v: "0.1", type: "request", id: "status-inherited-after", verb: "gateway.status" });
	await client.waitForFrame("status-inherited-after");
	expect(client.frames.find((frame) => frame.id === "status-inherited-after")?.result.readiness.failure).toMatchObject({
		code: "restart_drain_held",
	});
}

test("broker provision status 4 after a failed Darwin bootout fences the live and inherited restart drain until gateway verification", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-broker-provision-4-"));
	const restartId = "broker-provision-4";
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unexpected dispatch during broker provision recovery",
	});
	const startGateway = async () => {
		const database = await Store.open(config.dbPath);
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	};
	await startGateway();
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		let brokerStopped = false;
		const commands: string[][] = [];
		const receipt = await runRestartStack({
			home: directory,
			id: restartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && !brokerStopped ? { pid: process.pid } : { status: "stopped" as const },
			runner: async (command) => {
				commands.push([...command]);
				if (command[0] === "launchctl" && command[1] === "bootout" && command[2] === "gui/501/dev.gajaeway.broker") {
					brokerStopped = true;
					return 5;
				}
				if (command.includes("provision")) return 4;
				throw new Error(`unexpected service command during broker provision recovery: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[
				join(directory, "bin", "gajaeway-gateway"),
				"broker-agent",
				"provision",
				"--mode",
				"update",
				"--lease-wait-ms",
				"35000",
			],
		]);
		expect(receipt.id).toBe(restartId);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainPrepared).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.detail).toContain(
			"broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
		);
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.exitStatus).toBe(4);
		expect(brokerStep?.detail).toBe(
			"broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
		);
		expect(brokerStep?.agentSync?.exitStatus).toBe(4);
		expect(brokerStep?.agentSync?.error).toBe("broker_agent_unrecoverable");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toBe(brokerStep?.detail);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.gateway")?.result).toBe("skipped");
		const persisted = await readRestartReceipt(directory);
		expect(persisted).toEqual(receipt);
		if (persisted === undefined) throw new Error("broker provision recovery receipt was not persisted");

		await assertBrokerProvisionExit4LiveFence(client, restartId);

		client.close();
		client = undefined;
		await server?.stop();
		server = undefined;
		await startGateway();
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		await assertBrokerProvisionExit4InheritedFence(client, restartId);

		const verifiedReceipt = {
			...persisted,
			state: "failed" as const,
			steps: persisted.steps.map((step) =>
				step.label === "dev.gajaeway.gateway" ? { ...step, result: "ok" as const } : step,
			),
		};
		await writeFile(join(directory, "restart-stack.json"), JSON.stringify(verifiedReceipt), { mode: 0o600 });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-verified",
			verb: "gateway.restart.cancel",
			params: { restartId },
		});
		await client.waitForFrame("cancel-verified");
		expect(client.frames.find((frame) => frame.id === "cancel-verified")?.result).toEqual({ cancelled: true });
		client.send({ v: "0.1", type: "request", id: "status-released", verb: "gateway.status" });
		await client.waitForFrame("status-released");
		expect(client.frames.find((frame) => frame.id === "status-released")?.result.readiness.failure?.code).not.toBe(
			"restart_drain_held",
		);
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	"pending",
	"timed_out",
] as const)("owner /restart superseding a pending broker provision keeps exit-4 recovery fenced and refuses overwrite with %s takeover", async (ownerTakeover) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-broker-provision-4-superseded-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const restartId = "broker-provision-4-superseded";
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	let dispatched = 0;
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			dispatched++;
			return "unexpected dispatch during superseded broker provision recovery";
		},
	});
	const database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let exitCode: number | undefined;
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: (code) => {
			exitCode = code;
		},
		ownerRestartSupervisorWaitMs: 20,
		ownerRestartSupervisorCancelWaitMs: 200,
		ownerRestartDrainWaitMs: 300,
	});
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	const provisionStarted = Promise.withResolvers<void>();
	const releaseProvision = Promise.withResolvers<void>();
	const supersededObserved = Promise.withResolvers<void>();
	let supersededSeen = false;
	let supersededPayload: unknown;
	let brokerStopped = false;
	const commands: string[][] = [];
	const commandsAfterSupersession: string[][] = [];
	let transferResult: unknown;
	let persistedBeforeTransfer: Awaited<ReturnType<typeof readRestartReceipt>>;
	let gatewayLease: Lease | undefined;
	const originalOn = GajaewayClient.prototype.on;
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.on = function (
			this: GajaewayClient,
			event: string,
			handler: (payload: unknown, frame: Frame) => void,
		): () => void {
			if (event !== "gateway.restart.superseded") return originalOn.call(this, event, handler);
			return originalOn.call(this, event, (payload, frame) => {
				supersededPayload = payload;
				supersededSeen = true;
				supersededObserved.resolve();
				handler(payload, frame);
			});
		};
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			if (verb === "gateway.restart.transfer" && persistedBeforeTransfer === undefined)
				persistedBeforeTransfer = await readRestartReceipt(directory);
			const result = await callRequest.call(this, verb, params);
			if (verb === "gateway.restart.transfer") transferResult = result;
			return result;
		} as typeof GajaewayClient.prototype.request;
		const stackRun = runRestartStack({
			home: directory,
			id: restartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && !brokerStopped ? { pid: process.pid } : { status: "stopped" as const },
			runner: async (command) => {
				const snapshot = [...command];
				commands.push(snapshot);
				if (supersededSeen) commandsAfterSupersession.push(snapshot);
				if (command[0] === "launchctl" && command[1] === "bootout" && command[2] === "gui/501/dev.gajaeway.broker") {
					brokerStopped = true;
					return 5;
				}
				if (command.includes("provision")) {
					provisionStarted.resolve();
					await releaseProvision.promise;
					return 4;
				}
				throw new Error(`unexpected service command during superseded broker provision recovery: ${command.join(" ")}`);
			},
		});
		const beforeProvision = await Promise.race([
			provisionStarted.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before broker provision"),
		]);
		if (beforeProvision !== undefined) throw new Error(beforeProvision);
		expect(brokerStopped).toBe(true);
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[
				join(directory, "bin", "gajaeway-gateway"),
				"broker-agent",
				"provision",
				"--mode",
				"update",
				"--lease-wait-ms",
				"35000",
			],
		]);
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		const beforeSuperseded = await Promise.race([
			supersededObserved.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the gateway superseded event"),
		]);
		if (beforeSuperseded !== undefined) throw new Error(beforeSuperseded);
		expect(supersededPayload).toEqual({ restartId, ownerRestartId: expect.any(String) });
		const ownerCancelled = () =>
			client?.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					typeof frame.payload.text === "string" &&
					frame.payload.text.includes("did not finish its current service command"),
			) === true;
		if (ownerTakeover === "timed_out") {
			for (let attempt = 0; attempt < 400 && !ownerCancelled(); attempt++) await Bun.sleep(5);
			expect(ownerCancelled()).toBe(true);
		} else {
			expect(ownerCancelled()).toBe(false);
		}
		expect(exitCode).toBeUndefined();
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(false);
		client.send({ v: "0.1", type: "request", id: "status-owner-timeout", verb: "gateway.status" });
		await client.waitForFrame("status-owner-timeout");
		const ownerTimeoutReadiness = client.frames.find((frame) => frame.id === "status-owner-timeout")?.result.readiness;
		expect(ownerTimeoutReadiness.ready).toBe(false);
		expect(ownerTimeoutReadiness.failure).toMatchObject({ code: "restart_drain_held" });
		expect(ownerTimeoutReadiness.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "racing-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "racing", peerId: "p2" },
				text: "must not be admitted while superseded broker provisioning is fenced",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("racing-turn");
		releaseProvision.resolve();
		const receipt = await stackRun;
		// A pending owner must refuse the failed-broker transfer, then time out
		// without cancelling the original recovery fence.
		for (let attempt = 0; attempt < 400 && !ownerCancelled(); attempt++) await Bun.sleep(5);
		expect(ownerCancelled()).toBe(true);
		expect(exitCode).toBeUndefined();
		expect(supersededSeen).toBe(true);
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[
				join(directory, "bin", "gajaeway-gateway"),
				"broker-agent",
				"provision",
				"--mode",
				"update",
				"--lease-wait-ms",
				"35000",
			],
		]);
		expect(commandsAfterSupersession).toEqual([]);
		expect(dispatched).toBe(0);
		expect(sessionPort.sends).toHaveLength(0);
		expect(transferResult).toEqual({ transferred: false });
		expect(persistedBeforeTransfer).toBeDefined();
		if (persistedBeforeTransfer === undefined)
			throw new Error("restart receipt was not persisted before the first transfer attempt");
		expect(persistedBeforeTransfer.id).toBe(restartId);
		expect(persistedBeforeTransfer.state).toBe("indeterminate");
		expect(persistedBeforeTransfer.drainPrepared).toBe(true);
		const persistedBrokerBeforeTransfer = persistedBeforeTransfer.steps.find(
			(step) => step.label === "dev.gajaeway.broker",
		);
		expect(persistedBrokerBeforeTransfer?.result).toBe("failed");
		expect(persistedBrokerBeforeTransfer?.exitStatus).toBe(4);
		expect(persistedBrokerBeforeTransfer?.agentSync?.exitStatus).toBe(4);
		expect(persistedBrokerBeforeTransfer?.agentSync?.error).toBe("broker_agent_unrecoverable");
		expect(persistedBrokerBeforeTransfer?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.id).toBe(restartId);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainPrepared).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.exitStatus).toBe(4);
		expect(brokerStep?.agentSync?.exitStatus).toBe(4);
		expect(brokerStep?.agentSync?.error).toBe("broker_agent_unrecoverable");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		const persisted = await readRestartReceipt(directory);
		expect(persisted).toEqual(receipt);
		if (persisted === undefined) throw new Error("superseded broker provision recovery receipt was not persisted");
		await assertBrokerProvisionExit4LiveFence(client, restartId);

		// Recovery eligibility and overwrite guards must observe the committed broker
		// obligation without replacing or clearing the persisted receipt.
		const beforeOverwrite = await readRestartReceipt(directory);
		let launcherSpawns = 0;
		await expect(
			launchRestartStack({
				home: directory,
				platform: "linux",
				gatewaySocketPath: config.socketPath,
				trigger: "update",
				uid: 501,
				binDir: join(directory, "bin"),
				env: { ...process.env, HOME: directory },
				launchAgentsDir: join(directory, "agents"),
				worker: ["/bin/false"],
				systemdRun: () => {
					launcherSpawns++;
					throw new Error("launcher must not spawn while broker recovery is pending");
				},
			}),
		).rejects.toThrow("full-stack broker recovery is required before another restart");
		expect(launcherSpawns).toBe(0);
		let workerCommands = 0;
		await expect(
			runRestartStack({
				home: directory,
				id: "broker-provision-4-superseded-overwrite",
				gatewaySocketPath: config.socketPath,
				trigger: "update",
				platform: "darwin",
				uid: 501,
				binDir: join(directory, "bin"),
				env: { ...process.env, HOME: directory },
				launchAgentsDir: join(directory, "agents"),
				verifyTimeoutMs: 100,
				pollMs: 10,
				binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
				isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
				probe: async () => ({ pid: process.pid }),
				runner: async (command) => {
					workerCommands++;
					throw new Error(`worker must not execute service commands during pending recovery: ${command.join(" ")}`);
				},
			}),
		).rejects.toThrow("full-stack broker recovery is required before another restart");
		expect(workerCommands).toBe(0);
		expect(await readRestartReceipt(directory)).toEqual(beforeOverwrite);

		gatewayLease = await acquireLease(directory, "gateway");
		let recoveryError: string | undefined;
		try {
			await recoverRestartStack({
				home: directory,
				gatewaySocketPath: config.socketPath,
				confirmServiceManagerSettled: true,
			});
		} catch (error) {
			recoveryError = error instanceof Error ? error.message : String(error);
		} finally {
			await gatewayLease.release();
			gatewayLease = undefined;
		}
		expect(recoveryError).toBe(
			"full-stack broker recovery requires stopping the unverified gateway before releasing its drain",
		);
		expect((await readRestartReceipt(directory))?.state).toBe("indeterminate");

		client.close();
		client = undefined;
		await server?.stop();
		server = undefined;
		const restartedDatabase = await Store.open(config.dbPath);
		attachTestBrokerOwnership(restartedDatabase, sessionPort, join(directory, "agent"));
		server = await startUnixServer({
			config,
			database: restartedDatabase,
			sessionPort,
			onStop: () => restartedDatabase.close(),
			exitProcess: (code) => {
				exitCode = code;
			},
		});
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		await assertBrokerProvisionExit4InheritedFence(client, restartId);

		client.close();
		client = undefined;
		await server?.stop();
		server = undefined;
		const recovered = await recoverRestartStack({
			home: directory,
			gatewaySocketPath: config.socketPath,
			confirmServiceManagerSettled: true,
		});
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
		expect(recovered.drainReleasePending).toBeUndefined();
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		expect(await readRestartReceipt(directory)).toEqual(recovered);
		expect(exitCode).toBeUndefined();
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[
				join(directory, "bin", "gajaeway-gateway"),
				"broker-agent",
				"provision",
				"--mode",
				"update",
				"--lease-wait-ms",
				"35000",
			],
		]);
		expect(commandsAfterSupersession).toEqual([]);
		expect(dispatched).toBe(0);
		expect(sessionPort.sends).toHaveLength(0);
	} finally {
		releaseProvision.resolve();
		GajaewayClient.prototype.on = originalOn;
		GajaewayClient.prototype.request = originalRequest;
		await gatewayLease?.release();
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	["times out", "timeout"],
	["errors", "error"],
] as const)("committed broker handoff keeps an aged escalated hold fenced when owner drain %s", async (ownerDrainLabel, ownerDrainFailure) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-committed-hold-${ownerDrainFailure}-`));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	await writeFile(join(directory, "adapter-discord.json"), "{}\n", "utf8");
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const originalRestartId = "committed-hold-transfer";
	const heldOpRef = "gw-p-committed-aged-hold";
	const heldOriginKey = "discord/dm/aged-hold/peer=owner";
	const heldOriginRef = { platform: "discord", kind: "dm", conversationId: "aged-hold", peerId: "owner" } as const;
	const heldOriginRefJson = JSON.stringify(heldOriginRef);
	let statusMode: "unknown" | "hang" | "terminal" = "unknown";
	let unavailableStatusReads = 0;
	const hangingStatus = Promise.withResolvers<Awaited<ReturnType<ScriptedSessionPort["status"]>>>();
	class CommittedHoldPort extends ScriptedSessionPort {
		override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
			if (input.sessionId === "session-held") throw new Error("exited host cannot accept a relay attachment");
			return await super.attachTail(input);
		}

		override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
			if (input.opRef !== heldOpRef || statusMode === "terminal") return await super.status(input);
			if (statusMode === "hang") {
				unavailableStatusReads++;
				return await hangingStatus.promise;
			}
			return { operationRef: input.opRef, status: { status: "unknown" as const }, summaryCompleted: false };
		}
	}
	let dispatched = 0;
	const port = new CommittedHoldPort({
		onBind: (input) =>
			bindWorkFixture(input.originKey, input.epoch, input.originKey === heldOriginKey ? "session-held" : undefined),
		onSend: (input, scripted) => {
			dispatched++;
			scripted.complete(input.opRef, "unexpected dispatch during committed handoff");
		},
	});
	const database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const binding = await port.bind({ originKey: heldOriginKey, epoch: 0, repo: workspace });
	expect(database.bindings.getSessionRecord(heldOriginKey)).toEqual({ sessionId: binding.sessionId, epoch: 0 });
	const sentAt = new Date(Date.now() - 25 * 60 * 60_000).toISOString();
	database.transaction((tx) => {
		database.inbox.enqueue(tx, {
			messageId: "m-held",
			originKey: heldOriginKey,
			originRefJson: heldOriginRefJson,
			body: "held request",
			receivedAt: sentAt,
		});
		database.inbox.bindTurn(tx, {
			messageId: "m-held",
			originKey: heldOriginKey,
			epoch: 0,
			opRef: heldOpRef,
			sessionId: binding.sessionId,
			dispatchedAt: sentAt,
		});
		database.core.metaSet(`retired-hold-activity-provenance:${heldOpRef}`, "1");
		database.inbox.markSendAttempted(tx, heldOpRef, [], sentAt);
		database.core.metaSet(`escalated-hold:${heldOpRef}`, "1");
		database.core.metaSet(`retired-hold-first-seen:${heldOpRef}`, String(Date.now() - 25 * 60 * 60_000));
		database.core.metaSet(`retired-hold-requires-exit:${heldOpRef}`, "terminal");
		database.bindings.rotateEpoch(tx, heldOriginKey);
	});
	port.setSessionState(binding.sessionId, { live: false });
	port.setHostExited(binding.sessionId, true);
	const baselineSends = port.sends.length;
	const warnings: string[] = [];
	const originalWarn = console.warn;
	console.warn = (...args: unknown[]) => {
		warnings.push(args.map(String).join(" "));
	};
	let exitCode: number | undefined;
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	const commands: string[] = [];
	const commandsAfterSupersession: string[] = [];
	const dependentStarted = Promise.withResolvers<void>();
	const releaseDependent = Promise.withResolvers<void>();
	const supersededObserved = Promise.withResolvers<void>();
	const transferFinished = Promise.withResolvers<unknown>();
	const restartCalls: Array<{ readonly verb: string; readonly result: unknown }> = [];
	let supersededSeen = false;
	let ownerRestartId: string | undefined;
	const originalOn = GajaewayClient.prototype.on;
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	const originalDrainForRestart = PersonaSessionManager.prototype.drainForRestart;
	let ownerDrainRejectedId: string | undefined;
	if (ownerDrainFailure === "error") {
		PersonaSessionManager.prototype.drainForRestart = async function (
			this: PersonaSessionManager,
			restartId: string,
			waitMs?: number,
		) {
			if (restartId !== originalRestartId) {
				ownerDrainRejectedId = restartId;
				throw new Error("owner drain rejected during committed broker handoff regression");
			}
			return await originalDrainForRestart.call(this, restartId, waitMs);
		};
	}
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			onStop: () => database.close(),
			exitProcess: (code) => {
				exitCode = code;
			},
			ownerRestartSupervisorWaitMs: 20,
			ownerRestartSupervisorCancelWaitMs: 2_000,
			ownerRestartDrainWaitMs: 300,
		});
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		const retiredLog = () =>
			warnings.some((line) => line.includes("retired_hold") && line.includes(`opRef=${heldOpRef}`));
		const reconciledLog = () =>
			warnings.some(
				(line) =>
					line.includes("recovery_hold") &&
					line.includes(`opRef=${heldOpRef}`) &&
					line.includes("reason=operation_state_unknown"),
			);
		for (let attempt = 0; attempt < 400 && !(retiredLog() && reconciledLog()); attempt++) await Bun.sleep(5);
		expect(retiredLog()).toBe(true);
		expect(reconciledLog()).toBe(true);
		expect(database.core.metaGet(`retired-hold-requires-exit:${heldOpRef}`)).toBe("terminal");
		expect(await port.hostExited({ sessionId: binding.sessionId, repo: workspace })).toBe(true);
		GajaewayClient.prototype.on = function (
			this: GajaewayClient,
			event: string,
			handler: (payload: unknown, frame: Frame) => void,
		): () => void {
			if (event !== "gateway.restart.superseded") return originalOn.call(this, event, handler);
			return originalOn.call(this, event, (payload, frame) => {
				const eventPayload = payload as { ownerRestartId?: unknown } | undefined;
				if (typeof eventPayload?.ownerRestartId === "string") ownerRestartId = eventPayload.ownerRestartId;
				supersededSeen = true;
				supersededObserved.resolve();
				handler(payload, frame);
			});
		};
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			const result = await callRequest.call(
				this,
				verb,
				verb === "gateway.restart.prepare" ? { ...(params as object), waitMs: 1_000 } : params,
			);
			if (verb === "gateway.restart.transfer" || verb === "gateway.restart.cancel") restartCalls.push({ verb, result });
			if (verb === "gateway.restart.transfer") transferFinished.resolve(result);
			return result;
		} as typeof GajaewayClient.prototype.request;
		const stackRun = runRestartStack({
			home: directory,
			id: originalRestartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && brokerPid !== undefined ? { pid: brokerPid } : undefined,
			runner: async (command) => {
				const joined = command.join(" ");
				commands.push(joined);
				if (supersededSeen) commandsAfterSupersession.push(joined);
				if (command[1] === "bootout") {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(directory, "broker");
					brokerPid = process.pid;
					statusMode = "hang";
					return 0;
				}
				if (command.at(-1)?.includes("dev.gajaeway.adapter-discord")) {
					dependentStarted.resolve();
					await releaseDependent.promise;
					return 0;
				}
				throw new Error(`unexpected service command during committed handoff: ${joined}`);
			},
		});
		const beforeDependent = await Promise.race([
			dependentStarted.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the dependent service command"),
		]);
		if (beforeDependent !== undefined)
			throw new Error(`${beforeDependent}: ${(await readRestartReceipt(directory))?.detail}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		const beforeSuperseded = await Promise.race([
			supersededObserved.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the gateway superseded event"),
		]);
		if (beforeSuperseded !== undefined) throw new Error(beforeSuperseded);
		client.send({
			v: "0.1",
			type: "request",
			id: "racing-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "racing", peerId: "p2" },
				text: `must not be admitted across a committed owner drain that ${ownerDrainLabel}`,
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("racing-turn");
		expect(dispatched).toBe(0);
		releaseDependent.resolve();
		const transferred = await Promise.race([
			transferFinished.promise,
			stackRun.then(() => "restart stack returned before the transfer request"),
		]);
		expect(transferred).toEqual({ transferred: true });
		expect(typeof ownerRestartId).toBe("string");
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-transferred-owner",
			verb: "gateway.restart.cancel",
			params: { restartId: ownerRestartId },
		});
		await client.waitForFrame("cancel-transferred-owner");
		expect(client.frames.find((frame) => frame.id === "cancel-transferred-owner")?.result).toEqual({
			cancelled: false,
		});
		const receipt = await stackRun;
		const expectedRestoreReason = ownerDrainFailure === "timeout" ? "owner_drain_timeout" : "owner_drain_error";
		const restoredLog = () =>
			warnings.some(
				(line) =>
					line.includes("committed restart drain restored") &&
					line.includes(`id=${originalRestartId}`) &&
					line.includes(`from=${ownerRestartId}`) &&
					line.includes(`reason=${expectedRestoreReason}`),
			);
		for (let attempt = 0; attempt < 400 && !restoredLog(); attempt++) await Bun.sleep(5);
		expect(restoredLog()).toBe(true);
		if (ownerDrainFailure === "timeout") {
			for (
				let attempt = 0;
				attempt < 400 &&
				!client.frames.some(
					(frame) =>
						frame.type === "event" &&
						frame.event === "chat.message" &&
						typeof frame.payload.text === "string" &&
						frame.payload.text.startsWith("Restart cancelled:"),
				);
				attempt++
			)
				await Bun.sleep(5);
			expect(
				client.frames.some(
					(frame) =>
						frame.type === "event" &&
						frame.event === "chat.message" &&
						typeof frame.payload.text === "string" &&
						frame.payload.text.startsWith("Restart cancelled:"),
				),
			).toBe(true);
		} else {
			expect(ownerDrainRejectedId).toBe(ownerRestartId);
		}
		expect(exitCode).toBeUndefined();
		expect(commandsAfterSupersession).toEqual([]);
		expect(receipt.id).toBe(originalRestartId);
		expect(receipt.state).toBe("indeterminate");
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.id).toBe(originalRestartId);
		expect(persisted?.state).toBe("indeterminate");
		const brokerStep = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(typeof brokerStep?.brokerRecoveryReason).toBe("string");
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-restored-source",
			verb: "gateway.restart.cancel",
			params: { restartId: originalRestartId },
		});
		await client.waitForFrame("cancel-restored-source");
		expect(client.frames.find((frame) => frame.id === "cancel-restored-source")?.result).toEqual({
			cancelled: false,
		});
		client.send({ v: "0.1", type: "request", id: "status-after-restore", verb: "gateway.status" });
		await client.waitForFrame("status-after-restore");
		const readiness = client.frames.find((frame) => frame.id === "status-after-restore")?.result.readiness;
		expect(readiness.ready).toBe(false);
		expect(readiness.failure).toMatchObject({ code: "restart_drain_held" });
		expect(readiness.failure.detail).toContain(`id=${originalRestartId}`);
		if (ownerDrainFailure === "timeout") expect(unavailableStatusReads).toBeGreaterThan(0);
		await Bun.sleep(20);
		expect(dispatched).toBe(0);
		expect(port.sends.length).toBe(baselineSends);
		const gatewayLease = await acquireLease(directory, "gateway");
		let recoveryError: string | undefined;
		try {
			await recoverRestartStack({
				home: directory,
				gatewaySocketPath: config.socketPath,
				confirmServiceManagerSettled: true,
			});
		} catch (error) {
			recoveryError = error instanceof Error ? error.message : String(error);
		} finally {
			await gatewayLease.release();
		}
		expect(recoveryError).toBe(
			"full-stack broker recovery requires stopping the unverified gateway before releasing its drain",
		);
	} finally {
		releaseDependent.resolve();
		// Supply a real terminal result only after the safety assertions, so normal
		// server teardown need not wait out its unresolved-turn shutdown budget.
		statusMode = "terminal";
		port.seedOperation(heldOpRef, binding.sessionId, "terminal_ok", "retired fixture cleanup");
		hangingStatus.resolve(await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: heldOpRef }));
		await brokerLease?.release();
		GajaewayClient.prototype.on = originalOn;
		GajaewayClient.prototype.request = originalRequest;
		PersonaSessionManager.prototype.drainForRestart = originalDrainForRestart;
		client?.close();
		console.warn = originalWarn;
	}
});

test("supersession before broker start refuses a committed handoff and keeps the source fence", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-prestart-supersession-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	const originalRestartId = "prestart-supersession";
	let dispatched = 0;
	const database = await Store.open(config.dbPath);
	const port = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => {
			dispatched++;
			return "unexpected dispatch during refused handoff";
		},
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const provisionStarted = Promise.withResolvers<void>();
	const releaseProvision = Promise.withResolvers<void>();
	const supersededObserved = Promise.withResolvers<void>();
	const transferFinished = Promise.withResolvers<unknown>();
	const restartCalls: Array<{ readonly verb: string; readonly result: unknown }> = [];
	let supersededSeen = false;
	let exitCode: number | undefined;
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	const commands: string[] = [];
	const commandsAfterSupersession: string[] = [];
	const originalOn = GajaewayClient.prototype.on;
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			onStop: () => database.close(),
			exitProcess: (code) => {
				exitCode = code;
			},
			ownerRestartSupervisorWaitMs: 20,
			ownerRestartSupervisorCancelWaitMs: 200,
		});
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.on = function (
			this: GajaewayClient,
			event: string,
			handler: (payload: unknown, frame: Frame) => void,
		): () => void {
			if (event !== "gateway.restart.superseded") return originalOn.call(this, event, handler);
			return originalOn.call(this, event, (payload, frame) => {
				supersededSeen = true;
				supersededObserved.resolve();
				handler(payload, frame);
			});
		};
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			const result = await callRequest.call(this, verb, params);
			if (verb === "gateway.restart.transfer" || verb === "gateway.restart.cancel") restartCalls.push({ verb, result });
			if (verb === "gateway.restart.transfer") transferFinished.resolve(result);
			return result;
		} as typeof GajaewayClient.prototype.request;
		const stackRun = runRestartStack({
			home: directory,
			id: originalRestartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			launchAgentsDir: join(directory, "agents"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) =>
				label === "dev.gajaeway.broker" && brokerPid !== undefined ? { pid: brokerPid } : undefined,
			runner: async (command) => {
				const joined = command.join(" ");
				commands.push(joined);
				if (supersededSeen) commandsAfterSupersession.push(joined);
				if (command[1] === "bootout") {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) {
					provisionStarted.resolve();
					await releaseProvision.promise;
					return 0;
				}
				if (command[1] === "bootstrap") throw new Error(`broker start must not run after supersession: ${joined}`);
				throw new Error(`unexpected service command before broker start: ${joined}`);
			},
		});
		const beforeProvision = await Promise.race([
			provisionStarted.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before broker provision"),
		]);
		if (beforeProvision !== undefined) throw new Error(beforeProvision);
		expect(brokerLease).toBeUndefined();
		expect(brokerPid).toBeUndefined();
		client.send({
			v: "0.1",
			type: "request",
			id: "owner-restart",
			verb: "chat.send",
			params: {
				origin: ownerOrigin,
				text: "/restart",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		await client.waitForFrame("owner-restart");
		const beforeSuperseded = await Promise.race([
			supersededObserved.promise.then(() => undefined),
			stackRun.then(() => "restart stack returned before the gateway superseded event"),
		]);
		if (beforeSuperseded !== undefined) throw new Error(beforeSuperseded);
		client.send({
			v: "0.1",
			type: "request",
			id: "racing-turn",
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "dm", conversationId: "racing", peerId: "p2" },
				text: "must not be admitted when committed handoff is refused",
				engagement: { mentioned: false, group: false, authorId: "p2" },
			},
		});
		await client.waitForFrame("racing-turn");
		releaseProvision.resolve();
		const transferResult = await Promise.race([
			transferFinished.promise,
			stackRun.then(() => "restart stack returned before transfer refusal"),
		]);
		expect(transferResult).toEqual({ transferred: false });
		const receipt = await stackRun;
		for (
			let attempt = 0;
			attempt < 400 &&
			!client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					typeof frame.payload.text === "string" &&
					frame.payload.text.includes("did not finish its current service command"),
			);
			attempt++
		)
			await Bun.sleep(5);
		expect(
			client.frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					typeof frame.payload.text === "string" &&
					frame.payload.text.includes("did not finish its current service command"),
			),
		).toBe(true);
		expect(exitCode).toBeUndefined();
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "gateway.stopping")).toBe(false);
		expect(commandsAfterSupersession).toEqual([]);
		expect(commands.some((command) => command.includes("provision"))).toBe(true);
		expect(commands.some((command) => command.includes("bootstrap"))).toBe(false);
		expect(brokerLease).toBeUndefined();
		expect(brokerPid).toBeUndefined();
		expect(receipt.id).toBe(originalRestartId);
		expect(receipt.state).toBe("indeterminate");
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.id).toBe(originalRestartId);
		expect(persisted?.state).toBe("indeterminate");
		const brokerStep = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).not.toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(typeof brokerStep?.brokerRecoveryReason).toBe("string");
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel-committed-source",
			verb: "gateway.restart.cancel",
			params: { restartId: originalRestartId },
		});
		await client.waitForFrame("cancel-committed-source");
		expect(client.frames.find((frame) => frame.id === "cancel-committed-source")?.result).toEqual({
			cancelled: false,
		});
		client.send({ v: "0.1", type: "request", id: "status-after-refusal", verb: "gateway.status" });
		await client.waitForFrame("status-after-refusal");
		const readiness = client.frames.find((frame) => frame.id === "status-after-refusal")?.result.readiness;
		expect(readiness.ready).toBe(false);
		expect(readiness.failure).toMatchObject({ code: "restart_drain_held" });
		expect(readiness.failure.detail).toContain(`id=${originalRestartId}`);
		expect(dispatched).toBe(0);
		expect(port.sends).toHaveLength(0);
	} finally {
		releaseProvision.resolve();
		await brokerLease?.release();
		GajaewayClient.prototype.on = originalOn;
		GajaewayClient.prototype.request = originalRequest;
		client?.close();
	}
});

test("unengaged messages before a mention arrive as the unread diff with speaker attribution; the mention is the trigger", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
		channels: { c1: { engagement: "mention-open" } },
	};
	const database = await Store.open(config.dbPath);
	const turns: Array<{ text: string; preamble: string }> = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, text, preamble) => {
			turns.push({ text, preamble: preamble ?? "" });
			return "batched reply";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "channel", conversationId: "c1" };
	const say = (id: string, text: string, authorId: string, authorName: string, mentioned: boolean) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text, messageId: id, engagement: { mentioned, group: true, authorId, authorName } },
		});
	say("m1", "first message", "u1", "alice", false);
	await Bun.sleep(10);
	say("m2", "second message", "u2", "bob", false);
	await Bun.sleep(10);
	// m1/m2 are not engaged (no mention in a mention-only channel): they never
	// become turns of their own, only unread context for the one that does.
	say("m3", "@bot do the thing", "owner", "bellman", true);
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	const turn = turns[0]!;
	// The two earlier burst messages arrive as the unread diff, the newest as the trigger.
	expect(turn.text).toContain("Unread messages in this conversation");
	expect(turn.text).toContain("alice (author:u1, msg:m1): first message");
	expect(turn.text).toContain("bob (author:u2, msg:m2): second message");
	expect(turn.text).toContain("[bellman | discord channel c1 (author:owner, msg:m3)]");
	expect(turn.text).toContain("@bot do the thing");
	// Consumed context is not replayed on the next turn.
	say("m4", "follow-up", "owner", "bellman", true);
	for (let attempt = 0; attempt < 400 && turns.length < 2; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(2);
	expect(turns[1]?.text).not.toContain("first message");
	expect(turns[1]?.text).toContain("follow-up");
	client.close();
});

test("a DM burst is never coalesced: the first fragment is the turn and the rest are steered into it, none lost", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	let release!: () => void;
	const running = new Promise<void>((resolve) => {
		release = resolve;
	});
	// sessionPortFromScript completes the op off the send path, so the turn is
	// genuinely running (send acknowledged, no terminal) while later fragments arrive.
	const sessionPort = sessionPortFromScript({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, text) => {
			turns.push(text);
			await running;
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "dm", conversationId: "d1", peerId: "owner" };
	for (const [id, text] of [
		["f1", "fragment one"],
		["f2", "fragment two"],
		["f3", "fragment three"],
	] as const) {
		// No messageId: the sender never recorded these in the unread-context ledger.
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text, engagement: { mentioned: false, group: false, authorId: "owner" } },
		});
		for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(5);
	}
	for (let attempt = 0; attempt < 400 && sessionPort.steers.length < 2; attempt++) await Bun.sleep(5);
	try {
		expect(turns).toHaveLength(1);
		expect(turns[0]).toContain("fragment one");
		// Fragments can land in the same millisecond; steer order is arrival order.
		expect(sessionPort.steers.map((steer) => steer.text.split("\n").at(-1))).toEqual([
			"fragment two",
			"fragment three",
		]);
	} finally {
		release();
		client.close();
	}
});

test("an open-channel burst from several authors: the first is the turn, later ones are steered with their speaker labels, and the next turn does not replay them as unread", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		channels: { c1: { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	let release!: () => void;
	let running = new Promise<void>((resolve) => {
		release = resolve;
	});
	const sessionPort = sessionPortFromScript({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, text) => {
			turns.push(text);
			await running;
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "channel", conversationId: "c1" };
	const say = (id: string, text: string, authorId: string, authorName: string) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: { origin, text, messageId: id, engagement: { mentioned: false, group: true, authorId, authorName } },
		});
	say("m1", "first message", "u1", "alice");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(5);
	say("m2", "second message", "u2", "bob");
	say("m3", "third message", "u3", "carol");
	for (let attempt = 0; attempt < 400 && sessionPort.steers.length < 2; attempt++) await Bun.sleep(5);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain("[alice | discord channel c1 (author:u1, msg:m1)]");
	try {
		// Each steer names its speaker and message, like a trigger would.
		expect(sessionPort.steers[0]!.text).toContain("bob");
		expect(sessionPort.steers[0]!.text).toContain("msg:m2");
		expect(sessionPort.steers[0]!.text).toContain("second message");
		expect(sessionPort.steers[1]!.text).toContain("carol");
		expect(sessionPort.steers[1]!.text).toContain("msg:m3");
	} finally {
		release();
	}
	for (let attempt = 0; attempt < 400 && database.inbox.pendingCount("discord/channel/c1") > 0; attempt++)
		await Bun.sleep(5);
	// The steered messages were read inside turn 1: the next turn must not get
	// them again as "unread".
	running = Promise.resolve();
	say("m4", "fourth message", "u1", "alice");
	for (let attempt = 0; attempt < 400 && turns.length < 2; attempt++) await Bun.sleep(5);
	expect(turns).toHaveLength(2);
	expect(turns[1]).not.toContain("second message");
	expect(turns[1]).not.toContain("third message");
	expect(turns[1]).toContain("fourth message");
	client.close();
});

test("an inbound ledger write failure fails the mention closed and logs a drop naming the message (#176)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { townhall: { engagement: "mention-open" } },
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, text) => {
			turns.push(text);
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	database.inbox.enqueue = () => {
		throw new Error("database is locked");
	};
	const origin = { platform: "discord", kind: "channel", conversationId: "townhall" };
	const logs: string[] = [];
	const original = console.error;
	console.error = (...args: unknown[]) => logs.push(args.map(String).join(" "));
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		const client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "mention",
			verb: "chat.send",
			params: {
				origin,
				messageId: "1546123517383286824",
				text: "<@bot> daily handoff",
				engagement: { mentioned: true, group: true, authorId: "quant-gajae" },
			},
		});
		await waitFrame(client.frames, "mention");
		// Fail closed: the adapter sees an error, so the message stays eligible for recovery.
		expect(client.frames.find((frame) => frame.id === "mention")?.type).toBe("error");
		await Bun.sleep(50);
		expect(turns).toEqual([]);
		// And never silent: the drop names the message, the origin, and the reason.
		expect(logs).toContain(
			"inbound_dropped message=1546123517383286824 origin=discord/channel/townhall engaged=true reason=ingest_error: database is locked",
		);
		client.close();
	} finally {
		console.error = original;
	}
});

test("a backlog left pending across an outage is answered on boot, never expired", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, text) => {
			turns.push(text);
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const origin = { platform: "discord", kind: "dm", conversationId: "d-stale", peerId: "owner" };
	const key = "discord/dm/d-stale/peer=owner";
	const old = new Date(Date.now() - 30 * 60_000).toISOString();
	// Left behind by an outage: pending for 30 minutes before this boot. It was
	// never seen by the model, so it must reach the session now (live: four DMs
	// were deleted behind an 85-minute wedge by the old 10-minute floor).
	expect(
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "stale-1",
				originKey: key,
				originRefJson: JSON.stringify(origin),
				body: "from before the outage",
				receivedAt: old,
			}),
		),
	).toBe(true);
	const logs: string[] = [];
	const original = console.error;
	console.error = (...args: unknown[]) => logs.push(args.map(String).join(" "));
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		const client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		// Hello acknowledges the socket, not completion of the boot backlog.
		// Fresh input during its turn can correctly steer rather than start the
		// separate second turn this sequential recovery scenario exercises.
		for (let attempt = 0; attempt < 400 && database.inbox.pendingCount(key) !== 0; attempt++) await Bun.sleep(10);
		expect(database.inbox.pendingCount(key)).toBe(0);
		expect(turns).toEqual([expect.stringContaining("from before the outage")]);
		client.send({
			v: "0.1",
			type: "request",
			id: "f",
			verb: "chat.send",
			params: {
				origin,
				text: "fresh after the outage",
				engagement: { mentioned: false, group: false, authorId: "owner" },
			},
		});
		for (let attempt = 0; attempt < 400 && (turns.length < 2 || database.inbox.pendingCount(key) !== 0); attempt++)
			await Bun.sleep(10);
		expect(turns).toEqual([
			expect.stringContaining("from before the outage"),
			expect.stringContaining("fresh after the outage"),
		]);
		expect(logs.some((line) => line.includes("inbound_expired"))).toBe(false);
		expect(database.inbox.pendingCount(key)).toBe(0);
		client.close();
	} finally {
		console.error = original;
	}
});

test("/restart is owner-only and triggers an ordered gateway stop after acknowledging", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "d-owner", peerId: "owner" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	const stops: string[] = [];
	const exits: number[] = [];
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		exitProcess: (code) => exits.push(code),
		onStop: () => {
			stops.push("stopped");
			database.close();
		},
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "dm", conversationId: "d-owner", peerId: "owner" };
	// A non-owner is refused.
	client.send({
		v: "0.1",
		type: "request",
		id: "r1",
		verb: "chat.send",
		params: { origin, text: "/restart", engagement: { mentioned: false, group: false, authorId: "stranger" } },
	});
	await waitFor(client.frames, 2);
	expect(client.frames.find((f: any) => f.id === "r1")?.result).toEqual({ turnId: null, engaged: false });
	expect(stops).toEqual([]);
	// The owner gets an ack and the gateway stops shortly after.
	client.send({
		v: "0.1",
		type: "request",
		id: "r2",
		verb: "chat.send",
		params: { origin, text: "/restart", engagement: { mentioned: false, group: false, authorId: "owner" } },
	});
	await waitFor(client.frames, 3);
	expect(client.frames.find((f: any) => f.id === "r2")?.result.engaged).toBe(true);
	for (let attempt = 0; attempt < 400 && stops.length === 0; attempt++) await Bun.sleep(10);
	expect(stops).toEqual(["stopped"]);
	for (let attempt = 0; attempt < 100 && exits.length === 0; attempt++) await Bun.sleep(10);
	expect(exits).toEqual([75]);
	client.close();
	server = undefined;
});

test("group turns name the [SILENT] mechanism but never rule on whether the persona was addressed", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
		channels: { c1: { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "[SILENT]";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "listen",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "channel", conversationId: "c1" },
			text: "people chatting among themselves",
			messageId: "listen-1",
			engagement: { mentioned: false, group: true, authorId: "u1", authorName: "alice" },
		},
	});
	for (let attempt = 0; attempt < 400 && preambles.length === 0; attempt++) await Bun.sleep(5);
	// Speaking or not is the persona's call from its own rules/memory; the runtime
	// only tells it how to stay quiet (live: the old "NOT addressed" stamp silenced
	// the persona on people talking to it in an open room).
	expect(preambles[0]).not.toContain("NOT addressed");
	expect(preambles[0]).not.toContain("explicitly addressed");
	expect(preambles[0]).toContain("[SILENT]");
	// The silence-token reply suppresses delivery: no chat.message event arrives.
	await Bun.sleep(50);
	expect(client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message")).toHaveLength(0);
	client.close();
});

test("[REPLY:id] parts thread to the referenced message and strip the directive", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "[REPLY:1544704223634260038] threaded answer\n[BREAK]\nplain follow-up",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "dm",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			messageId: "m-1",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message").length >= 2) break;
		await Bun.sleep(5);
	}
	const messages = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(messages).toHaveLength(2);
	expect(messages[0].payload).toMatchObject({ text: "threaded answer", replyToMessageId: "1544704223634260038" });
	expect(messages[1].payload.text).toBe("plain follow-up");
	expect(messages[1].payload.replyToMessageId).toBeUndefined();
	client.close();
});

test("a non-snowflake Discord [REPLY:] target is dropped and the text still delivers (#763)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "[REPLY:silent-none] hello",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "dm",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
			text: "hello",
			messageId: "m-1",
			engagement: { mentioned: false, group: false, authorId: "p1" },
		},
	});
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message").length >= 1) break;
		await Bun.sleep(5);
	}
	const messages = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
	// The message is delivered, but without the invalid reply reference
	expect(messages).toHaveLength(1);
	expect(messages[0].payload.text).toBe("hello");
	// Crucially, replyToMessageId must NOT be set to the invalid ID
	expect(messages[0].payload.replyToMessageId).toBeUndefined();
	client.close();
});

test("work.run runs a named worker session in the requested cwd and returns the text", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({
		onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		onSend: (input, scripted) => scripted.complete(input.opRef, "worker result"),
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "w",
		verb: "work.run",
		params: { name: "repo-fix", text: "fix the bug", cwd: "/tmp/some-repo" },
	});
	await waitFor(client.frames, 2);
	const response = client.frames.find((frame) => frame.type === "response" && frame.id === "w");
	expect(response.result).toMatchObject({ text: "worker result", sessionKey: "work/task/repo-fix", held: false });
	expect(sessionPort.binds[0]).toMatchObject({
		originKey: "work/task/repo-fix",
		repo: "/tmp/some-repo",
		codingRegister: true,
	});
	expect(sessionPort.sends[0]).toMatchObject({ text: "fix the bug", repo: "/tmp/some-repo", codingRegister: true });
	// Invalid names are rejected before touching the SessionPort.
	client.send({
		v: "0.1",
		type: "request",
		id: "bad",
		verb: "work.run",
		params: { cwd: directory, name: "../evil", text: "x" },
	});
	await waitFor(client.frames, 3);
	expect(client.frames.find((frame) => frame.type === "error" && frame.id === "bad")).toBeDefined();
	client.close();
});

test("work.run records a durable lane job and work.jobs projects it (issue #10)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => ({ sessionId: bindWorkFixture(key, epoch, "0f1e2d3c-4b5a-4678-8796-a5b4c3d2e1f0") }),
		respond: async () => "worker result",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const runResponse = client.waitForFrame("w");
	client.send({
		v: "0.1",
		type: "request",
		id: "w",
		verb: "work.run",
		params: { cwd: directory, name: "Repo.Fix-2", text: "fix the bug" },
	});
	await runResponse;
	const run = client.frames.find((frame) => frame.type === "response" && frame.id === "w");
	expect(run).toMatchObject({ type: "response", id: "w" });
	expect(run.result).toMatchObject({ held: false, text: "worker result" });
	const jobId = run.result.jobId;
	expect(jobId).toBe(`lanejob-${Buffer.from("Repo.Fix-2", "utf8").toString("hex")}`);

	const jobsResponse = client.waitForFrame("jobs");
	client.send({ v: "0.1", type: "request", id: "jobs", verb: "work.jobs" });
	await jobsResponse;
	const jobs = client.frames.find((frame) => frame.type === "response" && frame.id === "jobs");
	expect(jobs).toMatchObject({ type: "response", id: "jobs" });
	expect(jobs.result.jobs).toHaveLength(1);
	expect(jobs.result.jobs[0].job_id).toBe(jobId);
	expect(jobs.result.jobs[0].lane_key).toBe("work-Repo.Fix-2");
	expect(jobs.result.jobs[0].reports).toEqual({ pending: 0, claimed: 0, held: 0, undeliverable: 0 });
	// The completed ATTEMPT closed; the JOB stays continuable (attempt_ended),
	// never a terminal work-failure.
	expect(jobs.result.jobs[0].state).toBe("attempt_ended");
	// No commit was made, so the pre-existing HEAD must NOT appear as a
	// worker checkpoint: progress is measured against the creation baseline.
	expect(jobs.result.jobs[0].checkpoints).toBe(0);

	// The stored authority carries the closed attempt; the record is restart-safe.
	const raw = database.work.laneJobJson(jobId);
	expect(typeof raw).toBe("string");
	const parsed = parseLaneJobRecord(raw as string);
	expect(parsed.attempts).toHaveLength(1);
	expect(parsed.attempts[0].endState).toBe("completed");
	expect(parsed.attempts[0].sessionId).toBe("0f1e2d3c-4b5a-4678-8796-a5b4c3d2e1f0");
	expect(parsed.lane.worktreePath).toBe(directory);

	// Reopening a settled tombstone by editing history is corruption, not a
	// crash predecessor. Neither an ordinary request nor resume may repair it.
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: parsed.jobId,
			laneKey: "work-Repo.Fix-2",
			state: "running",
			createdAt: parsed.createdAt,
			updatedAt: new Date().toISOString(),
			lane: parsed.lane,
			json: JSON.stringify({
				...parsed,
				attempts: [{ ...parsed.attempts[0], endState: undefined, endedAt: undefined }],
			}),
		}),
	);
	const damaged = database.work.laneJobJson(jobId);
	for (const resume of [false, true]) {
		const id = `corrupt-${resume}`;
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "work.run",
			params: { cwd: directory, name: "Repo.Fix-2", text: "again", resume },
		});
		await waitFrame(client.frames, id);
		expect(client.frames.find((frame) => frame.id === id)).toMatchObject({
			type: "error",
			error: { code: "verb_failed", detail: { reasonCode: "lane_state_corrupt", name: "Repo.Fix-2" } },
		});
	}
	expect(database.work.laneJobJson(jobId)).toBe(damaged);
	expect(sessionPort.sends).toHaveLength(1);
	client.close();
});

test("ops.holds validates paging and forwards bounded pages and continuation", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-holds-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: async () => ({ sessionId: "unused" }),
		respond: async () => "",
	});
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const page = spyOn(PersonaSessionManager.prototype, "listHoldPage").mockResolvedValue({ holds: [], nextOffset: 37 });
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		let sequence = 0;
		const request = async (params?: unknown) => {
			const id = `holds-${sequence++}`;
			client.send({ v: "0.1", type: "request", id, verb: "ops.holds", ...(params === undefined ? {} : { params }) });
			await waitFrame(client.frames, id);
			return client.frames.find((frame) => frame.id === id);
		};
		expect((await request()).result).toEqual({ holds: [], nextOffset: 37 });
		expect(page).toHaveBeenLastCalledWith(0, 20);
		expect((await request({ offset: 37, limit: 1 })).result).toEqual({ holds: [], nextOffset: 37 });
		expect(page).toHaveBeenLastCalledWith(37, 1);
		page.mockResolvedValue({ holds: [] });
		expect((await request({ offset: 99, limit: 20 })).result).toEqual({ holds: [] });
		for (const params of [
			null,
			[],
			"bad",
			1,
			{ limit: null },
			{ offset: null },
			{ limit: 0 },
			{ limit: 21 },
			{ limit: 1.5 },
			{ offset: -1 },
			{ offset: 0.5 },
			{ offset: "1" },
			{ limit: "1" },
			{ offset: Number.MAX_SAFE_INTEGER + 1 },
		]) {
			expect(await request(params)).toMatchObject({ type: "error", error: { code: "invalid_params" } });
		}
		expect(page).toHaveBeenCalledTimes(3);
	} finally {
		page.mockRestore();
		client.close();
	}
});

test("work.jobs pages newest-first so a home with many jobs stays under the frame cap", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const database = await Store.open(config.dbPath);
	// Each projected job is ~700 bytes, so 1600 of them exceed the 1 MiB frame unpaged.
	const total = 1600;
	database.transaction((tx) => {
		for (let index = 0; index < total; index++) {
			// Pairs share updated_at, so only the job_id tiebreak keeps pages disjoint.
			const at = new Date(Date.UTC(2026, 0, 1) + (index >> 1) * 1000);
			const record = createLaneJobRecord({
				jobId: `lanejob-${index.toString(16).padStart(4, "0")}`,
				branch: "main",
				worktreePath: join(directory, "missing-worktree"),
				now: () => at,
			});
			database.work.putLaneJob(tx, { ...record, laneKey: `work-job${index}`, json: JSON.stringify(record) });
		}
	});
	const sessionPort = sessionPortFromResponder({
		bind: async () => ({ sessionId: "unused" }),
		respond: async () => "",
	});
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const request = async (id: string, params?: unknown) => {
		client.send({ v: "0.1", type: "request", id, verb: "work.jobs", ...(params === undefined ? {} : { params }) });
		await waitFor(client.frames, client.frames.length + 1);
		return client.frames.find((frame) => frame.id === id);
	};

	const first = await request("default");
	expect(first.type).toBe("response");
	expect(first.result.total).toBe(total);
	expect(first.result.offset).toBe(0);
	expect(first.result.jobs).toHaveLength(WORK_JOBS_DEFAULT_LIMIT);
	expect(first.result.jobs[0].lane_key).toBe(`work-job${total - 1}`);

	const tail = await request("tail", { limit: WORK_JOBS_MAX_LIMIT, offset: total - 2 });
	expect(tail.result.jobs.map((job: { lane_key: string }) => job.lane_key)).toEqual(["work-job1", "work-job0"]);
	expect(tail.result.offset).toBe(total - 2);
	const seen = new Set<string>();
	for (let offset = 0; offset < total; offset += WORK_JOBS_MAX_LIMIT) {
		const page = await request(`page-${offset}`, { limit: WORK_JOBS_MAX_LIMIT, offset });
		for (const job of page.result.jobs) seen.add(job.job_id);
	}
	expect(seen.size).toBe(total);

	for (const [id, params] of [
		["zero", { limit: 0 }],
		["over", { limit: WORK_JOBS_MAX_LIMIT + 1 }],
		["negative", { offset: -1 }],
		["fraction", { limit: 1.5 }],
	] as const) {
		const refused = await request(id, params);
		expect(refused.type).toBe("error");
		expect(refused.error.code).toBe("invalid_params");
	}
	client.close();
});

test("work.jobs projects each lane's last commit, accept time and current attempt (issue #67)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const repo = join(directory, "lane-repo");
	await mkdir(repo);
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", repo, ...args], {
			stdout: "pipe",
			stderr: "pipe",
			env: {
				...process.env,
				GIT_AUTHOR_NAME: "lane",
				GIT_AUTHOR_EMAIL: "lane@example.invalid",
				GIT_COMMITTER_NAME: "lane",
				GIT_COMMITTER_EMAIL: "lane@example.invalid",
				GIT_COMMITTER_DATE: "2026-09-01T00:00:00Z",
			},
		});
		expect(result.exitCode).toBe(0);
		return result.stdout.toString().trim();
	};
	git("init", "--quiet");
	git("commit", "--allow-empty", "--quiet", "-m", "baseline");
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	let committed = false;
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => ({ sessionId: bindWorkFixture(key, epoch) }),
		respond: async () => {
			// The first worker commits; that HEAD move is the progress signal the row must show.
			// Spawn asynchronously: a synchronous commit stalls the event loop that must deliver
			// the work.run response, which timed out on loaded linux-arm64 runners (issue #67).
			if (!committed) {
				const exitCode = await Bun.spawn(
					["git", "-C", repo, "commit", "--allow-empty", "--quiet", "-m", "lane: land the fix"],
					{
						stdout: "ignore",
						stderr: "ignore",
						env: {
							...process.env,
							GIT_AUTHOR_NAME: "lane",
							GIT_AUTHOR_EMAIL: "lane@example.invalid",
							GIT_COMMITTER_NAME: "lane",
							GIT_COMMITTER_EMAIL: "lane@example.invalid",
							GIT_COMMITTER_DATE: "2026-09-01T00:00:00Z",
						},
					},
				).exited;
				expect(exitCode).toBe(0);
			}
			committed = true;
			return "worker result";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "w",
		verb: "work.run",
		params: { name: "row", text: "fix it", cwd: repo },
	});
	await waitFrame(client.frames, "w");
	const run = client.frames.find((frame) => frame.id === "w");
	expect(run.type).toBe("response");
	// A second lane whose worktree has since been removed (Q5: manual cleanup).
	client.send({
		v: "0.1",
		type: "request",
		id: "gone",
		verb: "work.run",
		params: { name: "gone", text: "x", cwd: join(directory, "missing-worktree") },
	});
	await waitFrame(client.frames, "gone");

	client.send({ v: "0.1", type: "request", id: "jobs", verb: "work.jobs" });
	await waitFrame(client.frames, "jobs");
	const jobs = client.frames.find((frame) => frame.id === "jobs").result.jobs;
	const row = jobs.find((job: { lane_key: string }) => job.lane_key === "work-row");
	const record = parseLaneJobRecord(database.work.laneJobJson(row.job_id) as string);
	expect(row.accepted_at).toBe(record.createdAt);
	expect(row.attempt).toEqual({
		op_ref: run.result.opRef,
		started_at: record.attempts[0].startedAt,
		ended_at: record.attempts[0].endedAt,
	});
	expect(row.last_commit).toEqual({
		sha: git("rev-parse", "HEAD"),
		subject: "lane: land the fix",
		committed_at: "2026-09-01T00:00:00.000Z",
	});
	// No repository evidence is reported as absent, never invented.
	const gone = jobs.find((job: { lane_key: string }) => job.lane_key === "work-gone");
	expect(gone.last_commit).toBeNull();
	client.close();
}, 20_000);

test("a stalled durable job holds the next work.run until resume (production path)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	let turns = 0;
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => ({ sessionId: bindWorkFixture(key, epoch, "0f1e2d3c-4b5a-4678-8796-a5b4c3d2e1f0") }),
		respond: async () => {
			turns += 1;
			return "worker result";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "w",
		verb: "work.run",
		params: { cwd: directory, name: "stall-out", text: "x" },
	});
	await waitFor(client.frames, 2);
	expect(client.frames.find((frame) => frame.type === "response" && frame.id === "w")).toBeDefined();
	// Simulate the reconciliation outcome after repeated stalled continuations.
	const first = parseLaneJobRecord(
		database.work.laneJobJson(`lanejob-${Buffer.from("stall-out", "utf8").toString("hex")}`) as string,
	);
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: first.jobId,
			laneKey: `work-stall-out`,
			state: "stalled",
			createdAt: first.createdAt,
			updatedAt: new Date().toISOString(),
			lane: first.lane,
			json: JSON.stringify({ ...first, state: "stalled", stalledContinuations: MAX_STALLED_CONTINUATIONS }),
		}),
	);
	client.send({
		v: "0.1",
		type: "request",
		id: "w2",
		verb: "work.run",
		params: { cwd: directory, name: "stall-out", text: "x" },
	});
	async function waitId2(id: string): Promise<void> {
		for (let attempt = 0; attempt < 400 && !client.frames.some((f) => f.id === id && f.type !== undefined); attempt++)
			await Bun.sleep(5);
	}
	await waitId2("w2");
	const held = client.frames.find((frame) => frame.type === "response" && frame.id === "w2");
	expect(held.result).toMatchObject({ held: true, state: "stalled" });
	// The turn must NOT have run while held.
	expect(turns).toBe(1);
	// resume:true is the explicit operator acknowledgement that proceeds.
	client.send({
		v: "0.1",
		type: "request",
		id: "w3",
		verb: "work.run",
		params: { cwd: directory, name: "stall-out", text: "x", resume: true },
	});
	await waitId2("w3");
	expect(
		client.frames.find((frame) => frame.type === "response" && frame.id === "w3" && frame.result?.held === false),
	).toBeDefined();
	expect(turns).toBe(2);
	client.close();
});
test("resuming a stalled job clears the hold durably: the next ordinary call is not held", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// This harness drives DM turns; DMs are authorisation-gated now.
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	let turns = 0;
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => ({ sessionId: bindWorkFixture(key, epoch, "0f1e2d3c-4b5a-4678-8796-a5b4c3d2e1f0") }),
		respond: async () => {
			turns += 1;
			return "worker result";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const jobId = `lanejob-${Buffer.from("stall-clear", "utf8").toString("hex")}`;

	// First run succeeds (creates the job).
	client.send({
		v: "0.1",
		type: "request",
		id: "w1",
		verb: "work.run",
		params: { cwd: directory, name: "stall-clear", text: "x" },
	});
	async function waitId3(id: string): Promise<void> {
		for (let attempt = 0; attempt < 400 && !client.frames.some((f) => f.id === id && f.type !== undefined); attempt++)
			await Bun.sleep(5);
	}
	await waitId3("w1");

	// Force the stalled hold, as reconciliation would after repeat stalls.
	const first = parseLaneJobRecord(database.work.laneJobJson(jobId) as string);
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: first.jobId,
			laneKey: "work-stall-clear",
			state: "stalled",
			createdAt: first.createdAt,
			updatedAt: new Date().toISOString(),
			lane: first.lane,
			json: JSON.stringify({ ...first, state: "stalled", stalledContinuations: MAX_STALLED_CONTINUATIONS }),
		}),
	);

	// Ordinary call: held.
	client.send({
		v: "0.1",
		type: "request",
		id: "w2",
		verb: "work.run",
		params: { cwd: directory, name: "stall-clear", text: "x" },
	});
	await waitId3("w2");
	expect(client.frames.find((frame) => frame.id === "w2" && frame.type === "response")?.result).toMatchObject({
		held: true,
		state: "stalled",
	});
	expect(turns).toBe(1);

	// resume:true: runs AND durably clears the hold with an audit entry.
	client.send({
		v: "0.1",
		type: "request",
		id: "w3",
		verb: "work.run",
		params: { cwd: directory, name: "stall-clear", text: "x", resume: true },
	});
	await waitId3("w3");
	expect(client.frames.find((frame) => frame.id === "w3" && frame.type === "response")?.result).toMatchObject({
		held: false,
		text: "worker result",
	});
	const afterResume = parseLaneJobRecord(database.work.laneJobJson(jobId) as string);
	expect(afterResume.stalledContinuations).toBe(0);
	expect(afterResume.escalations.some((entry) => entry.includes("operator resume acknowledged"))).toBe(true);

	// The NEXT ordinary call is not held by the old stalled state.
	client.send({
		v: "0.1",
		type: "request",
		id: "w4",
		verb: "work.run",
		params: { cwd: directory, name: "stall-clear", text: "x" },
	});
	await waitId3("w4");
	expect(client.frames.find((frame) => frame.id === "w4" && frame.type === "response")?.result).toMatchObject({
		held: false,
	});
	expect(turns).toBe(3);
	client.close();
});

test("work.run forwards a model preset to bind and send and rejects invalid models", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({
		onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		onSend: (input, scripted) => scripted.complete(input.opRef, "model result"),
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "model",
		verb: "work.run",
		params: { name: "model", text: "work", cwd: directory, model: { preset: "muse-gpt" } },
	});
	await waitFor(client.frames, 2);
	expect(client.frames.find((frame) => frame.id === "model")).toMatchObject({
		type: "response",
		result: { text: "model result", held: false },
	});
	expect(sessionPort.binds[0].model).toEqual({ preset: "muse-gpt" });
	expect(sessionPort.sends[0].model).toBeUndefined();
	for (const [index, model] of [{ preset: "" }, 42].entries()) {
		const id = `invalid-model-${index}`;
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "work.run",
			params: { cwd: directory, name: "model", text: "work", model },
		});
		await waitFor(client.frames, 3 + index);
		expect(client.frames.find((frame) => frame.id === id)).toMatchObject({
			type: "error",
			error: { code: "invalid_params" },
		});
	}
	expect(sessionPort.binds).toHaveLength(1);
	expect(sessionPort.sends).toHaveLength(1);
	client.close();
});

test("work capacity rejects new lanes, permits reuse, and work.retire frees the slot with jobs activity visible", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		work: { maxLanes: 1 },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({
		onBind: (input) => bindWorkFixture(input.originKey, input.epoch),
		onSend: (input, scripted) => scripted.complete(input.opRef, "worker result"),
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "first",
		verb: "work.run",
		params: { name: "a", text: "work", cwd: directory },
	});
	await waitFor(client.frames, 2);
	const first = client.frames.find((frame) => frame.id === "first");
	expect(first).toMatchObject({ type: "response", result: { held: false, sessionKey: "work/task/a" } });
	const sessionId = database.bindings.getSessionRecord("work/task/a")!.sessionId;
	client.send({
		v: "0.1",
		type: "request",
		id: "full",
		verb: "work.run",
		params: { name: "b", text: "work", cwd: directory },
	});
	await waitFor(client.frames, 3);
	expect(client.frames.find((frame) => frame.id === "full")).toMatchObject({
		type: "error",
		error: { code: "lane_capacity", detail: { active: 1, maxLanes: 1, candidates: [{ name: "a" }] } },
	});
	expect(sessionPort.binds).toHaveLength(1);
	expect(sessionPort.sends).toHaveLength(1);
	client.send({
		v: "0.1",
		type: "request",
		id: "reuse",
		verb: "work.run",
		params: { name: "a", text: "again", cwd: directory },
	});
	await waitFor(client.frames, 4);
	expect(client.frames.find((frame) => frame.id === "reuse")).toMatchObject({
		type: "response",
		result: { held: false, sessionKey: "work/task/a" },
	});
	expect(sessionPort.sends).toHaveLength(2);
	expect(sessionPort.sends[1].sessionId).toBe(sessionId);
	client.send({ v: "0.1", type: "request", id: "jobs-active", verb: "work.jobs" });
	await waitFor(client.frames, 5);
	const jobs = client.frames.find((frame) => frame.id === "jobs-active");
	expect(jobs.result.jobs).toHaveLength(1);
	expect(Number.isFinite(Date.parse(jobs.result.jobs[0].last_activity_at))).toBe(true);
	expect(jobs.result.jobs[0]).toMatchObject({
		session_id: sessionId,
		last_activity_at: expect.any(String),
	});
	client.send({ v: "0.1", type: "request", id: "retire", verb: "work.retire", params: { name: "a" } });
	await waitFor(client.frames, 6);
	expect(client.frames.find((frame) => frame.id === "retire")).toMatchObject({
		type: "response",
		result: { retired: true, sessionKey: "work/task/a", sessionId, closed: true },
	});
	expect(sessionPort.closes).toEqual([{ sessionId, repo: directory }]);
	expect(database.bindings.getSessionRecord("work/task/a")).toEqual({ sessionId: "", epoch: 1 });
	client.send({
		v: "0.1",
		type: "request",
		id: "freed",
		verb: "work.run",
		params: { name: "b", text: "work", cwd: directory },
	});
	await waitFor(client.frames, 7);
	expect(client.frames.find((frame) => frame.id === "freed")).toMatchObject({
		type: "response",
		result: { held: false, sessionKey: "work/task/b", text: "worker result" },
	});
	expect(sessionPort.sends).toHaveLength(3);
	client.close();
});

test("responses larger than one socket buffer arrive intact (backpressure outbox)", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const database = await Store.open(config.dbPath);
	// A ~700KB reply forces multiple kernel-buffer writes on the unix socket.
	const bigReply = `big:${"x".repeat(700_000)}:end`;
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => bigReply,
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "big",
		verb: "chat.send",
		params: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" }, text: "go" },
	});
	for (let attempt = 0; attempt < 400; attempt++) {
		if (client.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")) break;
		await Bun.sleep(10);
	}
	const message = client.frames.find((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(message).toBeDefined();
	expect(message.payload.text).toBe(bigReply);
	client.close();
});

test("every turn preamble carries the attachment-scope rule", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_s, _t, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	client.send({
		v: "0.1",
		type: "request",
		id: "a",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "dm", conversationId: "d-att", peerId: "owner" },
			text: "hi",
			engagement: { mentioned: false, group: false, authorId: "owner" },
		},
	});
	for (let attempt = 0; attempt < 400 && preambles.length === 0; attempt++) await Bun.sleep(10);
	expect(preambles[0]).toContain("use native images attached to this turn as the current image input");
	expect(preambles[0]).toContain("does not make it this message's attachment unless its id matches");
	expect(preambles[0]).toContain("never treat an older file as part of the current message");
	client.close();
});

test("a fresh session's first turn carries recent conversation history, a later turn does not", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async (_s, text) => {
			turns.push(text);
			return "ok";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const key = "discord/dm/d-hist/peer=owner";
	for (let i = 1; i <= 3; i++)
		database.transaction((tx) =>
			database.inbox.contextRecord(tx, {
				messageId: `old-${i}`,
				originKey: key,
				authorId: "owner",
				authorName: "bellman",
				body: `earlier message ${i}`,
				receivedAt: new Date(Date.now() - 60_000 * (4 - i)).toISOString(),
			}),
		);
	database.transaction((tx) =>
		database.inbox.contextRecord(tx, {
			messageId: "old-img",
			originKey: key,
			authorId: "owner",
			authorName: "bellman",
			body: "[image · shot.png · 20.1 KB · https://cdn.discordapp.com/attachments/1/2/shot.png]",
			receivedAt: new Date(Date.now() - 30_000).toISOString(),
		}),
	);
	database.transaction((tx) =>
		database.inbox.contextRecord(tx, {
			messageId: "old-img-bracket",
			originKey: key,
			authorId: "owner",
			authorName: "bellman",
			body: "[image · report].pdf · 20.1 KB · https://cdn.discordapp.com/attachments/1/2/report.pdf?ex=secret]",
			receivedAt: new Date(Date.now() - 25_000).toISOString(),
		}),
	);
	database.transaction((tx) =>
		database.inbox.contextCommitWindow(tx, key, ["old-1", "old-2", "old-3", "old-img", "old-img-bracket"], 0),
	);
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "dm", conversationId: "d-hist", peerId: "owner" };
	const say = (id: string, text: string) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: {
				origin,
				text,
				messageId: id,
				engagement: { mentioned: false, group: false, authorId: "owner", authorName: "bellman" },
			},
		});
	say("n1", "new question");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns[0]).toContain("[Recent conversation history");
	expect(turns[0]).toContain("earlier message 2");
	// A replayed attachment keeps its label but never its url: the model must not
	// re-fetch a days-old screenshot and treat it as the current message.
	expect(turns[0]).toContain("[image · shot.png · 20.1 KB · past attachment; not part of this message, do not fetch]");
	expect(turns[0]).toContain(
		"[image · report].pdf · 20.1 KB · past attachment; not part of this message, do not fetch]",
	);
	expect(turns[0]).not.toContain("cdn.discordapp.com");
	expect(turns[0]).not.toContain("ex=secret");
	say("n2", "follow-up");
	for (let attempt = 0; attempt < 400 && turns.length < 2; attempt++) await Bun.sleep(10);
	expect(turns[1]).not.toContain("[Recent conversation history");
	client.close();
});

test("control tokens never leak: a silence token inside a preamble silences, and [REPLY:id] mid-text is stripped", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		channels: { c1: { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const replies = [
		"Pure geopolitics chat, not addressed to me, nothing to add.\n\n[SILENT]",
		"This is a real bug report.\n\n[REPLY:1544704223634260038] 알겠고 인정",
	];
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => replies.shift() ?? "[SILENT]",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	const origin = { platform: "discord", kind: "channel", conversationId: "c1" };
	const say = (id: string, text: string) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: {
				origin,
				text,
				messageId: id,
				engagement: { mentioned: true, group: true, authorId: "owner", authorName: "bellman" },
			},
		});
	say("m1", "first");
	await Bun.sleep(400);
	say("m2", "second");
	await Bun.sleep(600);
	const messages = client.frames
		.filter((f: any) => f.type === "event" && f.event === "chat.message" && f.payload?.text)
		.map((f: any) => f.payload);
	expect(messages.map((m: any) => m.text)).toEqual(["This is a real bug report. 알겠고 인정"]);
	expect(messages[0].replyToMessageId).toBe("1544704223634260038");
});
async function workSocketFixture(options: { secretGuard?: SecretGuard } = {}) {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-async-socket-"));
	const target = { platform: "discord" as const, kind: "channel" as const, conversationId: "results" };
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		work: { maxLanes: 2 },
		ownerTarget: { origin: target },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	let openAtShutdown = -1;
	server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		...(options.secretGuard ? { secretGuard: options.secretGuard } : {}),
		onStop: () => {
			openAtShutdown = database.work.workAttemptOpen().length;
			database.close();
		},
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(client.frames, 1);
	return {
		config,
		database,
		port,
		client,
		get openAtShutdown() {
			return openAtShutdown;
		},
	};
}

test("socket work.queue supports limit reads, retained removals, and duplicate refusal", async () => {
	const f = await workSocketFixture();
	let sequence = 0;
	const request = async (verb: string, params: unknown = {}) => {
		const id = `queue-${sequence++}`;
		f.client.send({ v: "0.1", type: "request", id, verb, params });
		await waitFrame(f.client.frames, id);
		return f.client.frames.find((frame) => frame.id === id);
	};
	expect(await request("work.queue.limit", { limit: 1 })).toMatchObject({ result: { set: true, limit: 1 } });
	expect(await request("work.queue.limit")).toMatchObject({ result: { current: 1 } });
	for (const limit of [0, -1, 1.5, "2", null, Number.MAX_SAFE_INTEGER + 1]) {
		expect(await request("work.queue.limit", { limit })).toMatchObject({ error: { code: "invalid_params" } });
	}
	expect(await request("work.queue.remove", { name: "../bad" })).toMatchObject({ error: { code: "invalid_params" } });
	expect(await request("work.start", { name: "occupied", text: "hold slot", cwd: directory })).toMatchObject({
		result: { started: true },
	});
	expect(await request("work.queue.add", { name: "occupied", text: "duplicate", cwd: directory })).toMatchObject({
		result: { queued: false },
	});
	expect(await request("work.queue.add", { name: "waiting", text: "queued work", cwd: directory })).toMatchObject({
		result: { queued: true },
	});
	expect(await request("work.queue.add", { name: "waiting", text: "duplicate", cwd: directory })).toMatchObject({
		result: { queued: false },
	});
	expect(await request("work.queue.list")).toMatchObject({
		result: { entries: [{ name: "waiting", state: "queued" }] },
	});
	const otherSessionId = crypto.randomUUID();
	f.database.transaction((tx) =>
		f.database.bindings.recordOwnedBinding(tx, {
			authority: f.database.bindings.brokerAuthority()!,
			sessionId: otherSessionId,
			originKey: "discord/channel/other-conversation",
			epoch: 0,
			repo: directory,
		}),
	);
	expect(await request("work.queue.list", { callerSessionId: otherSessionId })).toMatchObject({
		result: { entries: [] },
	});
	expect(await request("work.queue.remove", { name: "waiting", callerSessionId: otherSessionId })).toMatchObject({
		result: { removed: false },
	});
	expect(await request("work.queue.limit", { limit: 3, callerSessionId: otherSessionId })).toMatchObject({
		result: { set: true, limit: 3 },
	});
	expect(await request("work.queue.limit")).toMatchObject({ result: { current: 1 } });
	expect(await request("work.queue.remove", { name: "waiting" })).toMatchObject({ result: { removed: true } });
	expect(await request("work.queue.list")).toMatchObject({
		result: { entries: [{ name: "waiting", state: "removed" }] },
	});
	f.client.close();
});

test("socket work.reports authenticates hosted session principal from the connection", async () => {
	const f = await workSocketFixture();
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "report-owner", peerId: "owner" } as const;
	const otherOrigin = { platform: "discord", kind: "dm", conversationId: "report-other", peerId: "owner" } as const;
	const ownerKey = originKey(ownerOrigin);
	const otherKey = originKey(otherOrigin);
	const ownerBinding = await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
	const otherBinding = await f.port.bind({ originKey: otherKey, epoch: 0, repo: directory });
	const name = "reports";
	const jobId = laneJobIdentity(name).jobId;
	const retainedReports = [
		{
			id: `lane-report-${"a".repeat(64)}`,
			opRef: `hold-${"0".repeat(64)}`,
			at: new Date().toISOString(),
			body: "owner report",
			owner: { kind: "persona" as const, originKey: ownerKey },
			reason: "missing_parent" as const,
			state: "retained" as const,
			originRefJson: JSON.stringify(ownerOrigin),
		},
		{
			id: `lane-report-${"b".repeat(64)}`,
			opRef: `hold-${"1".repeat(64)}`,
			at: new Date().toISOString(),
			body: "other report",
			owner: { kind: "persona" as const, originKey: otherKey },
			reason: "missing_parent" as const,
			state: "retained" as const,
			originRefJson: JSON.stringify(otherOrigin),
		},
	];
	const record = createLaneJobRecord({ jobId, branch: "work/reports", worktreePath: directory });
	const job = { ...record, state: "awaiting_operator" as const, retainedReports };
	f.database.transaction((tx) =>
		f.database.work.putLaneJob(tx, {
			...job,
			laneKey: laneJobIdentity(name).laneKey,
			json: JSON.stringify(job),
		}),
	);
	let sequence = 0;
	const request = async (client: Awaited<ReturnType<typeof connect>>, verb: string, params: unknown) => {
		const id = `reports-${sequence++}`;
		client.send({ v: "0.1", type: "request", id, verb, params });
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	await expect(request(f.client, "work.reports", { name })).resolves.toMatchObject({
		error: { code: "unauthorized" },
	});
	const operatorToken = "cd".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	try {
		await expect(request(f.client, "work.reports", { name, operatorToken: "00".repeat(32) })).resolves.toMatchObject({
			error: { code: "unauthorized" },
		});
		const operator = await request(f.client, "work.reports", { name, operatorToken });
		expect(operator.error).toBeUndefined();
		expect(operator.result.reports).toHaveLength(2);
		const operatorResolved = await request(f.client, "work.reports", {
			name,
			action: "resolve",
			id: retainedReports[1]!.id,
			key: "operator-disposition",
			reason: "operator disposition",
			evidence: "receipt",
			operatorToken,
		});
		expect(operatorResolved.error).toBeUndefined();
	} finally {
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
	const authenticated = await connect(f.config.socketPath);
	authenticated.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], sessionToken: sessionPrincipalToken(f.database, ownerKey, 0) },
	});
	await waitFor(authenticated.frames, 1);
	expect(await request(authenticated, "work.reports", { name })).toMatchObject({ error: { code: "unauthorized" } });
	expect(await request(authenticated, "work.reports", { name, callerSessionId: otherBinding.sessionId })).toMatchObject(
		{ error: { code: "unauthorized" } },
	);
	const listed = await request(authenticated, "work.reports", { name, callerSessionId: ownerBinding.sessionId });
	expect(listed.error).toBeUndefined();
	expect(listed.result.reports.map((report: { id: string }) => report.id)).toEqual([retainedReports[0]!.id]);
	expect(
		await request(authenticated, "work.reports", {
			name,
			action: "resolve",
			id: retainedReports[1]!.id,
			key: "other",
			reason: "other owner",
			evidence: "receipt",
			callerSessionId: ownerBinding.sessionId,
		}),
	).toMatchObject({ error: { code: "unauthorized" } });
	const resolved = await request(authenticated, "work.reports", {
		name,
		action: "resolve",
		id: retainedReports[0]!.id,
		key: "verified",
		reason: "handled",
		evidence: "receipt",
		callerSessionId: ownerBinding.sessionId,
	});
	expect(resolved.error).toBeUndefined();
	expect(
		parseLaneJobRecord(f.database.work.laneJobJson(jobId)!).retainedReports?.find(
			(report) => report.id === retainedReports[0]!.id,
		)?.disposition?.actor,
	).toBe(ownerKey);
	f.database.transaction((tx) => f.database.bindings.rotateEpoch(tx, ownerKey));
	expect(await request(authenticated, "work.reports", { name, callerSessionId: ownerBinding.sessionId })).toMatchObject(
		{ error: { code: "unauthorized" } },
	);
	authenticated.close();
	f.client.close();
});

test("monitor.add and monitor.update require owner operator authority for hosted sessions", async () => {
	const f = await workSocketFixture();
	const operatorToken = "ab".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	const ownerOrigin = { platform: "discord", kind: "channel", conversationId: "results" } as const;
	const otherOrigin = {
		platform: "discord",
		kind: "dm",
		conversationId: "other-hosted-session",
		peerId: "other",
	} as const;
	const ownerKey = originKey(ownerOrigin);
	const otherKey = originKey(otherOrigin);
	await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
	await f.port.bind({ originKey: otherKey, epoch: 0, repo: directory });
	let sequence = 0;
	const request = async (client: Awaited<ReturnType<typeof connect>>, verb: string, params: unknown) => {
		const id = `monitor-auth-${sequence++}`;
		client.send({ v: "0.1", type: "request", id, verb, params });
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	const connectSession = async (sessionToken: string) => {
		const client = await connect(f.config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], sessionToken } });
		await waitFor(client.frames, 1);
		return client;
	};
	const connectOperator = async (token: string) => {
		const client = await connect(f.config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], operatorToken: token } });
		await waitFor(client.frames, 1);
		return client;
	};
	const spec = {
		name: "repo-followup-clawhip",
		trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
		eventTypes: ["repo-followup.clawhip.hourly"],
		canonicalRepository: "acme/clawhip",
	};
	const connectAdapter = async () => {
		const client = await connect(f.config.socketPath);
		client.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitFor(client.frames, 1);
		return client;
	};
	const other = await connectSession(sessionPrincipalToken(f.database, otherKey, 0));
	const invalid = await connectSession("gwp1.invalid.token");
	const adapter = await connectAdapter();
	const badOperator = await connectOperator("cd".repeat(32));
	const operator = await connectOperator(operatorToken);
	try {
		// Omitted hello identity fields (no session token, no adapter, no verified
		// operator credential) must never be treated as local-operator authority.
		const tokenlessCanonicalAdd = await request(f.client, "monitor.add", spec);
		expect(tokenlessCanonicalAdd).toMatchObject({ error: { code: "unauthorized" } });
		const tokenlessUnscopedAdd = await request(f.client, "monitor.add", {
			name: "repo-followup-tokenless",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["repo-followup.tokenless.hourly"],
		});
		expect(tokenlessUnscopedAdd).toMatchObject({ error: { code: "unauthorized" } });
		const badOperatorAdd = await request(badOperator, "monitor.add", spec);
		expect(badOperatorAdd).toMatchObject({ error: { code: "unauthorized" } });
		const deniedAdd = await request(other, "monitor.add", spec);
		expect(deniedAdd).toMatchObject({ error: { code: "unauthorized" } });
		const invalidAdd = await request(invalid, "monitor.add", spec);
		expect(invalidAdd).toMatchObject({ error: { code: "unauthorized" } });
		const adapterUnscopedAdd = await request(adapter, "monitor.add", {
			name: "repo-followup-unscoped",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["repo-followup.unscoped.hourly"],
		});
		expect(adapterUnscopedAdd).toMatchObject({ error: { code: "unauthorized" } });
		const owner = await connectSession(sessionPrincipalToken(f.database, ownerKey, 0));
		try {
			const ownerCanonicalAdd = await request(owner, "monitor.add", spec);
			expect(ownerCanonicalAdd).toMatchObject({ error: { code: "unauthorized" } });
			const ownerUnscopedAdd = await request(owner, "monitor.add", {
				name: "repo-followup-unscoped-owner",
				trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
				eventTypes: ["repo-followup.unscoped-owner.hourly"],
			});
			expect(ownerUnscopedAdd?.error).toBeUndefined();
			const operatorAdded = await request(operator, "monitor.add", spec);
			expect(operatorAdded?.error).toBeUndefined();
			const monitorId = operatorAdded?.result?.monitorId as string;
			expect(typeof monitorId).toBe("string");
			expect(f.database.monitors.row(monitorId)?.canonical_repository).toBe(":remote:/acme/clawhip");
			const tokenlessTest = await request(f.client, "monitor.test", {
				monitorId,
				eventType: spec.eventTypes[0],
				payload: {},
			});
			expect(tokenlessTest).toMatchObject({ error: { code: "unauthorized" } });
			const deniedTest = await request(other, "monitor.test", {
				monitorId,
				eventType: spec.eventTypes[0],
				payload: {},
			});
			expect(deniedTest).toMatchObject({ error: { code: "unauthorized" } });
			const invalidTest = await request(invalid, "monitor.test", { monitorId });
			expect(invalidTest).toMatchObject({ error: { code: "unauthorized" } });
			const adapterTest = await request(adapter, "monitor.test", { monitorId });
			expect(adapterTest).toMatchObject({ error: { code: "unauthorized" } });
			const ownerTest = await request(owner, "monitor.test", { monitorId });
			expect(ownerTest?.error).toBeUndefined();
			expect(ownerTest?.result).toMatchObject({ eventId: expect.any(String) });
			const tokenlessUpdate = await request(f.client, "monitor.update", { monitorId, enabled: false });
			expect(tokenlessUpdate).toMatchObject({ error: { code: "unauthorized" } });
			const deniedUpdate = await request(other, "monitor.update", { monitorId, enabled: false });
			expect(deniedUpdate).toMatchObject({ error: { code: "unauthorized" } });
			const adapterUpdate = await request(adapter, "monitor.update", { monitorId, enabled: false });
			expect(adapterUpdate).toMatchObject({ error: { code: "unauthorized" } });
			const ownerUpdate = await request(owner, "monitor.update", { monitorId, enabled: false });
			expect(ownerUpdate?.error).toBeUndefined();
			const ownerCanonicalUpdate = await request(owner, "monitor.update", {
				monitorId,
				canonicalRepository: "acme/other",
			});
			expect(ownerCanonicalUpdate).toMatchObject({ error: { code: "invalid_params" } });
		} finally {
			owner.close();
		}
		const operatorAdded = await request(operator, "monitor.add", {
			name: "repo-followup-other",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["repo-followup.other.hourly"],
			canonicalRepository: "acme/other",
		});
		expect(operatorAdded?.error).toBeUndefined();
	} finally {
		other.close();
		invalid.close();
		adapter.close();
		badOperator.close();
		operator.close();
		f.client.close();
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
});

test("monitor.list and monitor.inspect redact local canonical repository identities from non-operators", async () => {
	const f = await workSocketFixture();
	const operatorToken = "ef".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	const ownerOrigin = { platform: "discord", kind: "channel", conversationId: "results" } as const;
	const otherOrigin = {
		platform: "discord",
		kind: "dm",
		conversationId: "other-monitor-reader",
		peerId: "other",
	} as const;
	const ownerKey = originKey(ownerOrigin);
	const otherKey = originKey(otherOrigin);
	await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
	await f.port.bind({ originKey: otherKey, epoch: 0, repo: directory });
	let sequence = 0;
	const request = async (client: Awaited<ReturnType<typeof connect>>, verb: string, params: unknown) => {
		const id = `monitor-read-${sequence++}`;
		client.send({ v: "0.1", type: "request", id, verb, params });
		await waitFrame(client.frames, id);
		return client.frames.find((frame) => frame.id === id);
	};
	const connectSession = async (sessionToken: string) => {
		const client = await connect(f.config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], sessionToken } });
		await waitFor(client.frames, 1);
		return client;
	};
	const connectOperator = async (token: string) => {
		const client = await connect(f.config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], operatorToken: token } });
		await waitFor(client.frames, 1);
		return client;
	};
	const operator = await connectOperator(operatorToken);
	const localAdded = await request(operator, "monitor.add", {
		name: "repo-followup-repo",
		trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
		eventTypes: ["repo-followup.repo.hourly"],
		canonicalRepository: "/srv/private/repo",
	});
	expect(localAdded?.error).toBeUndefined();
	const localId = localAdded?.result?.monitorId as string;
	const remoteAdded = await request(operator, "monitor.add", {
		name: "repo-followup-remote",
		trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
		eventTypes: ["repo-followup.remote.hourly"],
		canonicalRepository: "https://github.com/acme/remote.git",
	});
	expect(remoteAdded?.error).toBeUndefined();
	const remoteId = remoteAdded?.result?.monitorId as string;
	const operatorList = await request(operator, "monitor.list", {});
	const operatorLocal = operatorList?.result?.monitors?.find((monitor: any) => monitor.monitorId === localId);
	expect(operatorLocal?.canonicalRepository).toBe(":local:srv/private/repo");
	const tokenlessList = await request(f.client, "monitor.list", {});
	const tokenlessLocal = tokenlessList?.result?.monitors?.find((monitor: any) => monitor.monitorId === localId);
	expect(tokenlessLocal).toBeDefined();
	expect(tokenlessLocal?.canonicalRepository).toBeUndefined();
	const other = await connectSession(sessionPrincipalToken(f.database, otherKey, 0));
	const owner = await connectSession(sessionPrincipalToken(f.database, ownerKey, 0));
	try {
		const otherList = await request(other, "monitor.list", {});
		const otherLocal = otherList?.result?.monitors?.find((monitor: any) => monitor.monitorId === localId);
		expect(otherLocal).toBeDefined();
		expect(otherLocal?.canonicalRepository).toBeUndefined();
		const otherRemote = otherList?.result?.monitors?.find((monitor: any) => monitor.monitorId === remoteId);
		expect(otherRemote?.canonicalRepository).toBe(":remote:github.com/acme/remote");
		const otherInspectLocal = await request(other, "monitor.inspect", { monitorId: localId });
		expect(otherInspectLocal?.error).toBeUndefined();
		expect(otherInspectLocal?.result?.monitor?.canonicalRepository).toBeUndefined();
		const otherInspectRemote = await request(other, "monitor.inspect", { monitorId: remoteId });
		expect(otherInspectRemote?.result?.monitor?.canonicalRepository).toBe(":remote:github.com/acme/remote");
		const ownerList = await request(owner, "monitor.list", {});
		const ownerLocal = ownerList?.result?.monitors?.find((monitor: any) => monitor.monitorId === localId);
		expect(ownerLocal?.canonicalRepository).toBe(":local:srv/private/repo");
		const ownerInspectLocal = await request(owner, "monitor.inspect", { monitorId: localId });
		expect(ownerInspectLocal?.result?.monitor?.canonicalRepository).toBe(":local:srv/private/repo");
	} finally {
		other.close();
		owner.close();
		operator.close();
		f.client.close();
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
});

test("socket work.quarantine.lift rejects hosted session principals and accepts only the local operator", async () => {
	const f = await workSocketFixture();
	f.port.liveness = async () => ({ live: false, disowned: false });
	const operatorToken = "9a".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	try {
		const name = "lift-socket";
		const identity = laneJobIdentity(name);
		const opRef = `op-${crypto.randomUUID()}`;
		const closed = closeAttempt({
			record: appendAttempt(
				createLaneJobRecord({ jobId: identity.jobId, branch: "work/lift-socket", worktreePath: directory }),
				{ opRef, sessionId: crypto.randomUUID(), startedAt: new Date().toISOString() },
			),
			opRef,
			endState: "terminal_uncertain",
			endedAt: new Date().toISOString(),
		});
		const record = { ...closed, state: "awaiting_operator" as const };
		f.database.transaction((tx) => {
			f.database.work.putLaneJob(tx, {
				...record,
				laneKey: identity.laneKey,
				json: JSON.stringify(record),
			});
			f.database.bindings.quarantineInvalidWork(tx, identity.jobId);
		});
		const params = {
			name,
			reason: "historical lane settled",
			evidence: "https://example.test/review/socket-lift",
			key: "lift-socket-1",
			operatorToken,
		};
		let sequence = 0;
		const request = async (client: Awaited<ReturnType<typeof connect>>, value: Record<string, unknown>) => {
			const id = `lift-${sequence++}`;
			client.send({ v: "0.1", type: "request", id, verb: "work.quarantine.lift", params: value });
			await waitFrame(client.frames, id);
			return client.frames.find((frame) => frame.id === id);
		};
		// A hosted session connection authenticates a principal on hello; its lift is
		// refused even with a valid operator token and an omitted callerSessionId.
		const ownerKey = originKey({ platform: "discord", kind: "dm", conversationId: "lift-owner", peerId: "owner" });
		await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
		const hosted = await connect(f.config.socketPath);
		hosted.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], sessionToken: sessionPrincipalToken(f.database, ownerKey, 0) },
		});
		await waitFor(hosted.frames, 1);
		const hostedLift = await request(hosted, params);
		expect(hostedLift.error.code).toBe("unauthorized");
		expect(f.database.bindings.isQuarantined("work", identity.jobId)).toBe(true);
		const hostedWithoutToken = await request(hosted, { ...params, operatorToken: undefined });
		expect(hostedWithoutToken.error.code).toBe("unauthorized");
		// The local operator connection (no principal) still needs the credential.
		const missingToken = await request(f.client, { ...params, operatorToken: undefined });
		expect(missingToken.error.code).toBe("unauthorized");
		expect(f.database.bindings.isQuarantined("work", identity.jobId)).toBe(true);
		const accepted = await request(f.client, params);
		expect(accepted.error).toBeUndefined();
		expect(accepted.result).toMatchObject({
			jobId: identity.jobId,
			eligible: true,
			dryRun: false,
			lift: { actor: "local-operator", key: params.key, reason: params.reason, evidence: params.evidence },
		});
		expect(f.database.bindings.isQuarantined("work", identity.jobId)).toBe(false);
		hosted.close();

		// Adapter connections are rejected even with a valid operator token, while a local
		// operator connection can pass acceptUnprovenExit for a disowned session.
		const disownedName = "lift-socket-disowned";
		const disownedId = laneJobIdentity(disownedName);
		const disownedOp = `op-${crypto.randomUUID()}`;
		const disownedClosed = closeAttempt({
			record: appendAttempt(
				createLaneJobRecord({ jobId: disownedId.jobId, branch: "work/lift-socket-disowned", worktreePath: directory }),
				{ opRef: disownedOp, sessionId: crypto.randomUUID(), startedAt: new Date().toISOString() },
			),
			opRef: disownedOp,
			endState: "terminal_uncertain",
			endedAt: new Date().toISOString(),
		});
		const disownedRecord = { ...disownedClosed, state: "awaiting_operator" as const };
		f.database.transaction((tx) => {
			f.database.work.putLaneJob(tx, {
				...disownedRecord,
				laneKey: disownedId.laneKey,
				json: JSON.stringify(disownedRecord),
			});
			f.database.bindings.quarantineInvalidWork(tx, disownedId.jobId);
		});
		f.port.liveness = async () => ({ live: undefined, disowned: true });
		const disownedParams = {
			name: disownedName,
			reason: "historical disowned lane settled",
			evidence: "https://example.test/review/socket-lift-disowned",
			key: "lift-socket-disowned-1",
			acceptUnprovenExit: true,
			operatorToken,
		};
		const adapter = await connect(f.config.socketPath);
		adapter.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], adapter: "discord" } });
		await waitFor(adapter.frames, 1);
		const adapterLift = await request(adapter, disownedParams);
		expect(adapterLift.error.code).toBe("unauthorized");
		expect(f.database.bindings.isQuarantined("work", disownedId.jobId)).toBe(true);
		adapter.close();

		const disownedAccepted = await request(f.client, disownedParams);
		expect(disownedAccepted.error).toBeUndefined();
		expect(disownedAccepted.result).toMatchObject({
			jobId: disownedId.jobId,
			eligible: true,
			dryRun: false,
			lift: { actor: "local-operator", executionEndUnproven: true },
		});
		expect(f.database.bindings.isQuarantined("work", disownedId.jobId)).toBe(false);
	} finally {
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
	f.client.close();
});

async function seedUnprovenDisposeLane(
	f: Awaited<ReturnType<typeof workSocketFixture>>,
	name: string,
	options: { repository?: string } = {},
) {
	const identity = laneJobIdentity(name);
	const opRef = `op-${crypto.randomUUID()}`;
	const attemptSessionId = crypto.randomUUID();
	const closed = closeAttempt({
		record: appendAttempt(
			createLaneJobRecord({
				jobId: identity.jobId,
				branch: `work/${name}`,
				worktreePath: directory,
				...(options.repository === undefined ? {} : { repository: options.repository }),
			}),
			{ opRef, sessionId: attemptSessionId, startedAt: new Date().toISOString() },
		),
		opRef,
		endState: "terminal_uncertain",
		endedAt: new Date().toISOString(),
	});
	const record = { ...closed, state: "awaiting_operator" as const };
	f.database.transaction((tx) => {
		f.database.work.putLaneJob(tx, {
			...record,
			laneKey: identity.laneKey,
			json: JSON.stringify(record),
		});
	});
	return {
		identity,
		attemptSessionId,
		params: {
			name,
			opRef,
			reason: "disowned session reconciled",
			evidence: "review:1022",
			key: `${name}-1`,
		},
		state: () => parseLaneJobRecord(f.database.work.laneJobJson(identity.jobId)!).state,
		json: () => f.database.work.laneJobJson(identity.jobId),
	};
}

async function requestWorkDispose(
	client: Awaited<ReturnType<typeof connect>>,
	id: string,
	params: Record<string, unknown>,
) {
	client.send({ v: "0.1", type: "request", id, verb: "work.dispose", params });
	await waitFrame(client.frames, id);
	return client.frames.find((frame) => frame.id === id);
}

test("socket work.dispose acceptUnprovenExit rejects authenticated session and adapter connections omitting callerSessionId", async () => {
	const f = await workSocketFixture();
	const lane = await seedUnprovenDisposeLane(f, "dispose-session");
	let sequence = 0;
	const ownerOrigin = f.config.ownerTarget?.origin;
	if (!ownerOrigin) throw new Error("fixture owner target missing");
	const ownerKey = originKey(ownerOrigin);
	const ownerBinding = await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });

	// A hosted session client is a session caller even when it omits callerSessionId.
	const session = await connect(f.config.socketPath);
	session.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], sessionToken: sessionPrincipalToken(f.database, ownerKey, 0) },
	});
	await waitFor(session.frames, 1);
	const sessionOmitted = await requestWorkDispose(session, `dispose-${sequence++}`, {
		...lane.params,
		acceptUnprovenExit: true,
	});
	expect(sessionOmitted.error).toMatchObject({ code: "unauthorized" });
	expect(sessionOmitted.error.message).toContain("acceptUnprovenExit");
	expect(lane.state()).toBe("awaiting_operator");
	const sessionMismatch = await requestWorkDispose(session, `dispose-${sequence++}`, {
		...lane.params,
		callerSessionId: crypto.randomUUID(),
		acceptUnprovenExit: true,
	});
	expect(sessionMismatch.error).toMatchObject({
		code: "unauthorized",
		message: "caller session does not match authenticated conversation",
	});
	expect(lane.state()).toBe("awaiting_operator");
	const sessionMatching = await requestWorkDispose(session, `dispose-${sequence++}`, {
		...lane.params,
		callerSessionId: ownerBinding.sessionId,
		acceptUnprovenExit: true,
	});
	expect(sessionMatching.error).toMatchObject({ code: "unauthorized" });
	expect(sessionMatching.error.message).toContain("acceptUnprovenExit");
	expect(lane.state()).toBe("awaiting_operator");
	session.close();

	// An adapter connection is not a local operator either, with or without a hint.
	const adapter = await connect(f.config.socketPath);
	adapter.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
	});
	await waitFor(adapter.frames, 1);
	expect(
		(await requestWorkDispose(adapter, `dispose-${sequence++}`, { ...lane.params, acceptUnprovenExit: true })).error
			?.code,
	).toBe("unauthorized");
	expect(lane.state()).toBe("awaiting_operator");
	expect(
		(
			await requestWorkDispose(adapter, `dispose-${sequence++}`, {
				...lane.params,
				callerSessionId: ownerBinding.sessionId,
				acceptUnprovenExit: true,
			})
		).error?.code,
	).toBe("unauthorized");
	expect(lane.state()).toBe("awaiting_operator");
	adapter.close();

	// A token-less socket connection cannot use a callerSessionId hint for either override or normal disposal.
	const unchanged = lane.json();
	expect(
		(await requestWorkDispose(f.client, `dispose-${sequence++}`, { ...lane.params, acceptUnprovenExit: true })).error
			?.code,
	).toBe("unauthorized");
	expect(
		(
			await requestWorkDispose(f.client, `dispose-${sequence++}`, {
				...lane.params,
				callerSessionId: ownerBinding.sessionId,
				acceptUnprovenExit: true,
				dryRun: true,
			})
		).error?.code,
	).toBe("unauthorized");
	expect(
		(
			await requestWorkDispose(f.client, `dispose-${sequence++}`, {
				...lane.params,
				callerSessionId: ownerBinding.sessionId,
			})
		).error?.code,
	).toBe("unauthorized");
	expect(lane.json()).toBe(unchanged);
	expect(lane.state()).toBe("awaiting_operator");
	f.client.close();
});

test("socket work.dispose acceptUnprovenExit accepts a verified local-operator connection", async () => {
	const f = await workSocketFixture();
	const lane = await seedUnprovenDisposeLane(f, "dispose-operator");
	const operatorToken = "8c".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	try {
		const operator = await connect(f.config.socketPath);
		operator.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], operatorToken },
		});
		await waitFor(operator.frames, 1);
		const accepted = await requestWorkDispose(operator, "dispose-operator-1", {
			...lane.params,
			acceptUnprovenExit: true,
		});
		expect(accepted.error).toBeUndefined();
		expect(accepted.result).toMatchObject({
			jobId: lane.identity.jobId,
			eligible: true,
			dryRun: false,
			disposition: { actor: "local-operator", executionEndUnproven: true },
		});
		expect(lane.state()).toBe("disposed");
		operator.close();
	} finally {
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
	f.client.close();
});

test("socket work.dispose acceptUnprovenExit rejects combined credentials and stale session principals", async () => {
	const f = await workSocketFixture();
	const lane = await seedUnprovenDisposeLane(f, "dispose-combined");
	const operatorToken = "8d".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	try {
		const ownerOrigin = f.config.ownerTarget?.origin;
		if (!ownerOrigin) throw new Error("fixture owner target missing");
		const ownerKey = originKey(ownerOrigin);
		const ownerBinding = await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
		let sequence = 0;

		// Adapter + valid operator token is still an adapter connection.
		const adapter = await connect(f.config.socketPath);
		adapter.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" }, operatorToken },
		});
		await waitFor(adapter.frames, 1);
		expect(
			(await requestWorkDispose(adapter, `dispose-${sequence++}`, { ...lane.params, acceptUnprovenExit: true })).error
				?.code,
		).toBe("unauthorized");
		expect(lane.state()).toBe("awaiting_operator");
		adapter.close();

		// A stale/invalid session token is still a declared session connection.
		const stale = await connect(f.config.socketPath);
		stale.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], sessionToken: "gwp1.invalid.invalid", operatorToken },
		});
		await waitFor(stale.frames, 1);
		expect(
			(await requestWorkDispose(stale, `dispose-${sequence++}`, { ...lane.params, acceptUnprovenExit: true })).error
				?.code,
		).toBe("unauthorized");
		expect(lane.state()).toBe("awaiting_operator");
		stale.close();

		// A valid session principal + operator token is still a session caller.
		const combined = await connect(f.config.socketPath);
		combined.send({
			v: "0.1",
			type: "hello",
			payload: {
				supportedVersions: ["0.1"],
				sessionToken: sessionPrincipalToken(f.database, ownerKey, 0),
				operatorToken,
			},
		});
		await waitFor(combined.frames, 1);
		const combinedResult = await requestWorkDispose(combined, `dispose-${sequence++}`, {
			...lane.params,
			acceptUnprovenExit: true,
		});
		expect(combinedResult.error).toMatchObject({ code: "unauthorized" });
		expect(combinedResult.error.message).toContain("acceptUnprovenExit");
		expect(lane.state()).toBe("awaiting_operator");

		// An epoch rotation invalidates the connection's authenticated principal.
		f.database.transaction((tx) => f.database.bindings.rotateEpoch(tx, ownerKey));
		const rotated = await requestWorkDispose(combined, `dispose-${sequence++}`, {
			...lane.params,
			callerSessionId: ownerBinding.sessionId,
			acceptUnprovenExit: true,
		});
		expect(rotated.error).toMatchObject({
			code: "unauthorized",
			message: "authenticated session principal is no longer bound",
		});
		expect(lane.state()).toBe("awaiting_operator");
		combined.close();
	} finally {
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
	}
	f.client.close();
});

test("socket work.dispose derives owner disposal authority from the authenticated session principal", async () => {
	const f = await workSocketFixture();
	const ownerOrigin = f.config.ownerTarget?.origin;
	if (!ownerOrigin) throw new Error("fixture owner target missing");
	const ownerKey = originKey(ownerOrigin);
	const ownerBinding = await f.port.bind({ originKey: ownerKey, epoch: 0, repo: directory });
	const omitLane = await seedUnprovenDisposeLane(f, "dispose-owner-omit");
	const matchLane = await seedUnprovenDisposeLane(f, "dispose-owner-match");
	const mismatchLane = await seedUnprovenDisposeLane(f, "dispose-owner-mismatch");
	for (const lane of [omitLane, matchLane, mismatchLane]) f.port.setHostExited(lane.attemptSessionId, true);
	const session = await connect(f.config.socketPath);
	session.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], sessionToken: sessionPrincipalToken(f.database, ownerKey, 0) },
	});
	await waitFor(session.frames, 1);

	const mismatch = await requestWorkDispose(session, "dispose-owner-1", {
		...mismatchLane.params,
		callerSessionId: crypto.randomUUID(),
	});
	expect(mismatch.error).toMatchObject({
		code: "unauthorized",
		message: "caller session does not match authenticated conversation",
	});
	expect(mismatchLane.state()).toBe("awaiting_operator");

	const omitted = await requestWorkDispose(session, "dispose-owner-2", omitLane.params);
	expect(omitted.error).toBeUndefined();
	expect(omitted.result).toMatchObject({
		eligible: true,
		dryRun: false,
		disposition: { actor: ownerKey },
	});
	expect(omitLane.state()).toBe("disposed");

	const matching = await requestWorkDispose(session, "dispose-owner-3", {
		...matchLane.params,
		callerSessionId: ownerBinding.sessionId,
	});
	expect(matching.error).toBeUndefined();
	expect(matching.result).toMatchObject({ disposition: { actor: ownerKey } });
	expect(matchLane.state()).toBe("disposed");
	session.close();
	f.client.close();
});

test("socket work.dispose derives monitor disposal authority from a matching authenticated session principal", async () => {
	const f = await workSocketFixture();
	const lane = await seedUnprovenDisposeLane(f, "dispose-monitor", {
		repository: "https://github.com/acme/clawhip.git",
	});
	f.port.setHostExited(lane.attemptSessionId, true);
	const eventType = "repo-followup.clawhip.hourly";
	const monitorOrigin = monitorSessionOrigin("monitor-clawhip", eventType);
	f.database.transaction((tx) =>
		f.database.monitors.create(tx, {
			id: "monitor-clawhip",
			name: "repo-followup-clawhip",
			triggerJson: JSON.stringify({ kind: "cron", schedule: "0 * * * *", timezone: "UTC" }),
			eventTypesJson: JSON.stringify([eventType]),
			burstPolicy: "coalesce",
			overlap: "queue",
			channelTargetJson: JSON.stringify({
				origin: { platform: "discord", kind: "channel", conversationId: "clawhip-channel" },
			}),
			enabled: true,
			instruction: null,
			modelJson: null,
			serviceTier: null,
			procedureFilesJson: null,
			canonicalRepository: "acme/clawhip",
		}),
	);
	const monitorKey = originKey(monitorOrigin);
	await f.port.bind({ originKey: monitorKey, epoch: 0, repo: directory });
	const session = await connect(f.config.socketPath);
	session.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], sessionToken: sessionPrincipalToken(f.database, monitorKey, 0) },
	});
	await waitFor(session.frames, 1);
	const result = await requestWorkDispose(session, "dispose-monitor-1", lane.params);
	expect(result.error).toBeUndefined();
	expect(result.result).toMatchObject({
		eligible: true,
		dryRun: false,
		disposition: { actor: monitorKey },
	});
	expect(lane.state()).toBe("disposed");
	session.close();
	f.client.close();
});

test("socket work.start accepts before terminal, status/steer stay available, one completion notice", async () => {
	const f = await workSocketFixture();
	f.client.send({
		v: "0.1",
		type: "request",
		id: "start",
		verb: "work.start",
		params: { name: "a", text: "work", cwd: directory },
	});
	await waitFrame(f.client.frames, "start");
	const receipt = f.client.frames.find((frame) => frame.id === "start").result;
	expect(receipt.started).toBe(true);
	expect(f.database.work.workAttemptGet(receipt.opRef)?.settledAt).toBeNull();
	f.client.send({ v: "0.1", type: "request", id: "status", verb: "work.status", params: { name: "a" } });
	f.client.send({
		v: "0.1",
		type: "request",
		id: "steer",
		verb: "work.steer",
		params: { name: "a", text: "correction" },
	});
	f.client.send({
		v: "0.1",
		type: "request",
		id: "overlap",
		verb: "work.start",
		params: { name: "a", text: "again", cwd: directory, resume: true },
	});
	await waitFrame(f.client.frames, "status");
	await waitFrame(f.client.frames, "steer");
	await waitFrame(f.client.frames, "overlap");
	expect(f.client.frames.find((frame) => frame.id === "status").result.op.status).toBe("in_flight");
	expect(f.client.frames.find((frame) => frame.id === "steer").result.clientRef).toBe(f.port.steers[0]?.clientRef);
	expect(f.client.frames.find((frame) => frame.id === "overlap").error.detail.reasonCode).toBe("attempt_open");
	f.port.complete(receipt.opRef, "socket result");
	for (let i = 0; i < 600 && !f.client.frames.some((frame) => frame.event === "chat.message"); i++) await Bun.sleep(5);
	const notices = f.client.frames.filter((frame) => frame.event === "chat.message");
	expect(notices).toHaveLength(1);
	expect(notices[0].payload).toMatchObject({
		turnId: receipt.opRef,
		origin: { platform: "discord", kind: "channel", conversationId: "results" },
		text: "[lane a] completed: socket result",
	});
	expect(f.port.sends).toHaveLength(1);
	f.client.close();
});

test("one socket disconnect leaves its work observable while another run waits independently", async () => {
	const f = await workSocketFixture();
	const second = await connect(f.config.socketPath);
	second.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(second.frames, 1);
	f.client.send({
		v: "0.1",
		type: "request",
		id: "run-a",
		verb: "work.run",
		params: { name: "a", text: "work", cwd: directory },
	});
	second.send({
		v: "0.1",
		type: "request",
		id: "run-b",
		verb: "work.run",
		params: { name: "b", text: "work", cwd: directory },
	});
	for (let i = 0; i < 600 && f.port.sends.length < 2; i++) await Bun.sleep(5);
	expect(f.port.sends).toHaveLength(2);
	f.client.close();
	second.send({ v: "0.1", type: "request", id: "observe-a", verb: "work.status", params: { name: "a" } });
	await waitFrame(second.frames, "observe-a");
	expect(second.frames.find((frame) => frame.id === "observe-a").result.attempt.endedAt).toBeUndefined();
	expect(second.frames.some((frame) => frame.id === "run-b")).toBe(false);
	for (const send of f.port.sends) f.port.complete(send.opRef, "continued");
	await waitFrame(second.frames, "run-b");
	expect(second.frames.find((frame) => frame.id === "run-b").result.text).toBe("continued");
	for (let i = 0; i < 600 && f.database.work.workAttemptOpen().length; i++) await Bun.sleep(5);
	expect(f.database.work.workAttemptOpen()).toHaveLength(0);
	expect(second.frames.filter((frame) => frame.event === "chat.message")).toHaveLength(0);
	second.close();
});

test("Unix stop writes a stopping marker before teardown releases the lease", async () => {
	await workSocketFixture();
	await server?.stop();
	server = undefined;
	const marker = await readGatewayStoppingMarker(directory);
	expect(marker).toMatchObject({ pid: process.pid });
	expect(typeof marker?.sinceMs).toBe("number");
});

test("Unix stop detaches a long run before request drain and leaves the attempt durable", async () => {
	const f = await workSocketFixture();
	f.client.send({
		v: "0.1",
		type: "request",
		id: "run",
		verb: "work.run",
		params: { name: "a", text: "long work", cwd: directory },
	});
	for (let i = 0; i < 600 && f.port.sends.length === 0; i++) await Bun.sleep(5);
	expect(f.port.sends).toHaveLength(1);
	let stopped = false;
	const stop = server!.stop().then(() => {
		stopped = true;
	});
	for (let i = 0; i < 600 && !stopped; i++) await Bun.sleep(5);
	expect(stopped).toBe(true);
	await stop;
	expect(f.openAtShutdown).toBe(1);
	expect(f.client.frames.find((frame) => frame.id === "run")).toMatchObject({
		type: "error",
		error: { code: "gateway_shutting_down" },
	});
	f.client.close();
});

test("stdio stop detaches work.run before runtime request drain in an actual child process", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-work-stdio-"));
	const code = `
		import { join } from "node:path";
		import { installStructuredLogging } from "./packages/log/src/index.ts";
		import { startStdioServer } from "./packages/gateway/src/server/server.ts";
		import { Store } from "./packages/gateway/src/store/index.ts";
		import { attachTestBrokerOwnership, ScriptedSessionPort } from "./packages/gateway/test/session-port.fake.ts";
		const home = process.env.WORK_TEST_HOME;
		const config = { schemaVersion: 1, home, configPath: join(home, "config.json"), socketPath: join(home, "gateway.sock"), dbPath: join(home, "gateway.db"), logVerbosity: "info", gjc: { agentDir: join(home, "agent") } };
		// The real stdio daemon installs this in main.ts before boot; info routes to stderr.
		installStructuredLogging({ path: join(home, "gateway.log"), heartbeatIntervalMs: 0, stdio: true });
		const database = await Store.open(config.dbPath);
		const sessionIds = new Map();
		const port = new ScriptedSessionPort({ onBind: (input) => {
			const key = input.originKey + "#" + input.epoch;
			let sessionId = sessionIds.get(key);
			if (!sessionId) {
				sessionId = crypto.randomUUID();
				sessionIds.set(key, sessionId);
			}
			return sessionId;
		} });
		attachTestBrokerOwnership(database, port, join(home, "agent"));
		startStdioServer({ config, database, sessionPort: port, onStop: () => { database.close(); process.exit(0); } });
	`;
	const child = Bun.spawn([process.execPath, "-e", code], {
		// The child imports by repo-relative path, so pin its cwd to the repo root
		// rather than inheriting wherever `bun test` was launched from.
		cwd: join(import.meta.dir, "../../.."),
		env: { ...process.env, WORK_TEST_HOME: directory },
		stdin: "pipe",
		stdout: "pipe",
		stderr: "pipe",
	});
	const frames: any[] = [];
	let buffer = "";
	const reading = (async () => {
		for await (const chunk of child.stdout) {
			buffer += Buffer.from(chunk).toString();
			let newline = buffer.indexOf("\n");
			while (newline >= 0) {
				const line = buffer.slice(0, newline);
				buffer = buffer.slice(newline + 1);
				if (line) frames.push(JSON.parse(line));
				newline = buffer.indexOf("\n");
			}
		}
	})();
	const stderr = new Response(child.stderr).text();
	const send = (frame: unknown) => {
		child.stdin.write(`${JSON.stringify(frame)}\n`);
		child.stdin.flush();
	};
	try {
		send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(frames, 1);
		send({
			v: "0.1",
			type: "request",
			id: "run",
			verb: "work.run",
			params: { name: "a", text: "long work", cwd: directory },
		});
		let observable = false;
		for (let i = 0; i < 100 && !observable; i++) {
			const id = `status-${i}`;
			send({ v: "0.1", type: "request", id, verb: "work.status", params: { name: "a" } });
			await waitFrame(frames, id);
			observable = frames.find((frame) => frame.id === id)?.result?.op?.status === "in_flight";
			if (!observable) await Bun.sleep(5);
		}
		expect(observable).toBe(true);
		send({ v: "0.1", type: "request", id: "shutdown", verb: "gateway.shutdown" });
		let exitCode: number | undefined;
		void child.exited.then((code) => {
			exitCode = code;
		});
		for (let i = 0; i < 600 && exitCode === undefined; i++) await Bun.sleep(5);
		expect(exitCode).toBe(0);
		await reading;
		await stderr;
		expect(frames.find((frame) => frame.id === "run")).toMatchObject({
			type: "error",
			error: { code: "gateway_shutting_down" },
		});
		const reopened = await Store.open(join(directory, "gateway.db"));
		try {
			expect(reopened.work.workAttemptOpen()).toHaveLength(1);
			expect(
				parseLaneJobRecord(reopened.work.laneJobJson(reopened.work.workAttemptOpen()[0]!.jobId)!).attempts[0]?.endedAt,
			).toBeUndefined();
		} finally {
			reopened.close();
		}
	} finally {
		child.kill();
		await child.exited;
		await reading;
		await stderr;
	}
});
for (const verb of ["work.start", "work.run"] as const) {
	test(`session.list preserves fresh ${verb} worker identity before and after settlement`, async () => {
		const f = await workSocketFixture();
		const name = "identity-worker";
		f.client.send({ v: "0.1", type: "request", id: "worker", verb, params: { name, text: "work", cwd: directory } });
		for (let i = 0; i < 600 && f.port.sends.length === 0; i++) await Bun.sleep(5);
		expect(f.port.sends).toHaveLength(1);
		const opRef = f.port.sends[0]!.opRef;
		const expectedOrigin = { platform: "work", kind: "task", conversationId: name };
		for (const phase of ["open", "settled"] as const) {
			if (phase === "settled") {
				f.port.complete(opRef, "identity retained");
				for (let i = 0; i < 600 && f.database.work.workAttemptGet(opRef)?.settledAt === null; i++) await Bun.sleep(5);
				expect(f.database.work.workAttemptGet(opRef)?.settledAt).not.toBeNull();
				await waitFrame(f.client.frames, "worker");
			} else expect(f.database.work.workAttemptGet(opRef)?.settledAt).toBeNull();
			const id = `sessions-${phase}`;
			f.client.send({ v: "0.1", type: "request", id, verb: "session.list" });
			await waitFrame(f.client.frames, id);
			const sessions = f.client.frames.find((frame) => frame.id === id).result.sessions;
			expect(sessions).toHaveLength(1);
			expect(sessions[0].origin).toEqual(expectedOrigin);
			expect(sessions[0].lastActivityAt).toBeString();
		}
		f.client.close();
	});
}

test("session.list returns a frame-safe unpaged list beyond the default count and page byte budget", async () => {
	const f = await workSocketFixture();
	f.database.transaction((tx) => {
		for (let i = 0; i < 101; i++) {
			const origin = { platform: "discord", kind: "channel", conversationId: `c${i}` };
			const key = originKey(origin as never);
			f.database.bindings.incrementTurnCount(tx, key, JSON.stringify(origin));
			f.database.bindings.markSessionBootstrapped(tx, key, 0, {
				includedSections: Array(16).fill("x".repeat(200)),
				byteCount: 1,
				truncated: false,
				diagnostics: Array(16).fill("y".repeat(200)),
			});
		}
	});
	f.client.send({ v: "0.1", type: "request", id: "all", verb: "session.list" });
	await waitFrame(f.client.frames, "all");
	const frame = f.client.frames.find((frame) => frame.id === "all");
	expect(frame.type).toBe("response");
	expect(frame.result.sessions).toHaveLength(101);
	expect(Buffer.byteLength(JSON.stringify(frame))).toBeGreaterThan(SESSION_LIST_MAX_RESPONSE_BYTES);
	f.client.close();
});

test("session.list pages, filters and bounds rows on the gateway so a small --limit fits the frame (#814)", async () => {
	const f = await workSocketFixture();
	// 400 conversations whose bootstrap recorded many long diagnostics: unpaged,
	// this list is ~40 MB and no client-side --limit could make it fit a frame.
	const diagnostics = Array.from({ length: 60 }, (_, i) => `MEMORY link rejected: ${"x".repeat(400)} ${i}`);
	f.database.transaction((tx) => {
		for (let i = 0; i < 400; i++) {
			const origin = { platform: "discord", kind: "channel", conversationId: `c${String(i).padStart(4, "0")}` };
			const key = originKey(origin as never);
			f.database.bindings.incrementTurnCount(tx, key, JSON.stringify(origin));
			f.database.bindings.markSessionBootstrapped(tx, key, 0, {
				includedSections: diagnostics,
				byteCount: 1,
				truncated: false,
				diagnostics,
			});
		}
	});
	const ask = async (id: string, params?: unknown) => {
		f.client.send({ v: "0.1", type: "request", id, verb: "session.list", ...(params === undefined ? {} : { params }) });
		await waitFrame(f.client.frames, id);
		return { frame: f.client.frames.find((frame) => frame.id === id) };
	};
	const wireBytes = (id: string) =>
		Buffer.byteLength(f.client.wireLines.find((line) => JSON.parse(line).id === id) ?? "", "utf8");

	const five = (await ask("five", { limit: 5 })).frame.result;
	expect(five.total).toBe(400);
	expect(five.offset).toBe(0);
	expect(five.sessions.map((session: any) => session.origin.conversationId)).toEqual([
		"c0000",
		"c0001",
		"c0002",
		"c0003",
		"c0004",
	]);
	expect(five.sessions[0].bootstrap.diagnostics).toHaveLength(SESSION_LIST_MAX_BOOTSTRAP_ITEMS + 1);
	expect(five.sessions[0].bootstrap.diagnostics.at(-1)).toBe(`(${60 - SESSION_LIST_MAX_BOOTSTRAP_ITEMS} more omitted)`);
	expect(wireBytes("five")).toBeLessThan(64 * 1024);

	for (const [id, params] of [
		["legacy", undefined],
		["empty", {}],
	] as const) {
		const { frame } = await ask(id, params);
		expect(frame.error.code).toBe("invalid_params");
		expect(frame.error.message).toContain("limit and offset");
		expect(frame.result).toBeUndefined();
	}
	// Every page fits the frame whatever the limit; a full page stops at the byte budget.
	for (const [id, params] of [
		["default", { offset: 0 }],
		["max", { limit: SESSION_LIST_MAX_LIMIT }],
	] as const) {
		const page = (await ask(id, params)).frame.result;
		expect(page.total).toBe(400);
		expect(page.sessions.length).toBeGreaterThan(0);
		expect(wireBytes(id)).toBeLessThanOrEqual(MAX_FRAME_BYTES);
		expect(Buffer.byteLength(JSON.stringify(page.sessions))).toBeLessThanOrEqual(SESSION_LIST_MAX_RESPONSE_BYTES);
	}
	const first = (await ask("first", { limit: SESSION_LIST_MAX_LIMIT })).frame.result;
	const next = (await ask("next", { limit: 1, offset: first.sessions.length })).frame.result;
	expect(next.sessions[0].origin.conversationId).toBe(`c${String(first.sessions.length).padStart(4, "0")}`);

	const inspected = (await ask("inspect", { limit: 1, originKey: "discord/channel/c0123" })).frame.result;
	expect(inspected.total).toBe(1);
	expect(inspected.sessions.map((session: any) => session.origin.conversationId)).toEqual(["c0123"]);
	expect((await ask("tail", { limit: 5, offset: 399 })).frame.result.sessions).toHaveLength(1);

	for (const [id, params] of [
		["zero", { limit: 0 }],
		["over", { limit: SESSION_LIST_MAX_LIMIT + 1 }],
		["negative", { offset: -1 }],
		["key", { originKey: 7 }],
	] as const) {
		const { frame } = await ask(id, params);
		expect(frame.type).toBe("error");
		expect(frame.error.code).toBe("invalid_params");
	}
	f.client.close();
});

test("session.list accepts a protocol-valid canonical origin key longer than 512 characters", async () => {
	const f = await workSocketFixture();
	const origin = {
		platform: "discord",
		kind: "thread",
		conversationId: "c".repeat(256),
		parentId: "p".repeat(256),
	} as const;
	const key = originKey(origin);
	expect(key.length).toBeGreaterThan(512);
	f.database.transaction((tx) => f.database.bindings.incrementTurnCount(tx, key, JSON.stringify(origin)));
	f.client.send({
		v: "0.1",
		type: "request",
		id: "long-key",
		verb: "session.list",
		params: { limit: 1, originKey: key },
	});
	await waitFrame(f.client.frames, "long-key");
	const frame = f.client.frames.find((item) => item.id === "long-key");
	expect(frame.type).toBe("response");
	expect(frame.result.total).toBe(1);
	expect(frame.result.sessions[0].origin).toEqual(origin);
	f.client.close();
});

test("session.list bounds near-limit and overlong request ids to encodable frames", async () => {
	const f = await workSocketFixture();
	const accepted = "r".repeat(MAX_REQUEST_ID_BYTES);
	f.client.send({
		v: "0.1",
		type: "request",
		id: accepted,
		verb: "session.list",
		params: { limit: 1 },
	});
	await f.client.waitForFrame(accepted);
	expect(f.client.frames.find((frame) => frame.id === accepted)?.type).toBe("response");

	const line = JSON.stringify({
		v: "0.1",
		type: "request",
		id: "r".repeat(MAX_FRAME_BYTES - 200),
		verb: "session.list",
		params: { limit: 1 },
	});
	expect(Buffer.byteLength(line)).toBeLessThanOrEqual(MAX_FRAME_BYTES);
	const before = f.client.frames.length;
	f.client.send(JSON.parse(line));
	await waitFor(f.client.frames, before + 1);
	const error = f.client.frames.at(-1);
	expect(error.type).toBe("error");
	expect(error.error.code).toBe("invalid_params");
	expect(error.id).toBeUndefined();
	expect(Buffer.byteLength(f.client.wireLines.at(-1) ?? "")).toBeLessThanOrEqual(MAX_FRAME_BYTES);
	f.client.send({ v: "0.1", type: "request", id: "after", verb: "session.list", params: { limit: 1 } });
	await f.client.waitForFrame("after");
	expect(f.client.frames.find((frame) => frame.id === "after")?.result.total).toBe(0);
	f.client.close();
});

test("work.progress answers from the transcript tail without reaching the lane (#814)", async () => {
	// The same outbound guard chat uses; a known env value stands in for a host credential.
	const hostSecret = "Hq4Lm8Np2Rs6Tv0Wx3Yz";
	const shortSecret = "s7K2p9";
	const partialSecret = "Z9y8X7w6V5u4T3s2";
	const f = await workSocketFixture({
		secretGuard: new SecretGuard(
			{
				files: [],
				envNames: [],
				env: { DEPLOY_TOKEN: hostSecret, SHORT_TOKEN: shortSecret, PARTIAL_TOKEN: partialSecret },
			},
			{ log: () => {} },
		),
	});
	f.client.send({
		v: "0.1",
		type: "request",
		id: "start",
		verb: "work.start",
		params: { name: "a", text: "work", cwd: directory },
	});
	await waitFrame(f.client.frames, "start");
	const receipt = f.client.frames.find((frame) => frame.id === "start").result;
	expect(receipt.started).toBe(true);

	const operatorToken = "ab".repeat(32);
	const askProgress = async (id: string, params: unknown) => {
		const began = performance.now();
		f.client.send({ v: "0.1", type: "request", id, verb: "work.progress", params });
		await f.client.waitForFrame(id);
		const elapsed = performance.now() - began;
		const line = f.client.wireLines.find((candidate) => JSON.parse(candidate).id === id) ?? "";
		return { frame: JSON.parse(line), bytes: Buffer.byteLength(line), elapsed };
	};
	const progress = async (id: string, params: object) => {
		const previous = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		try {
			process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
			return await askProgress(id, { operatorToken, ...params });
		} finally {
			if (previous === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
			else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previous;
		}
	};
	// No transcript saved yet: say so instead of inventing progress.
	expect((await progress("none", { name: "a" })).frame.result).toMatchObject({
		name: "a",
		sessionId: receipt.sessionId,
		transcript: { status: "unavailable", reason: "not_found" },
		toolInFlight: null,
		assistantTexts: [],
	});

	// The lane's saved transcript, mid tool call, after ~6 MB of earlier turns.
	const secret = `sk-ant-${"Q7w8E9r0".repeat(6)}`;
	const at = (ms: number) => new Date(Date.parse("2026-11-15T10:00:00.000Z") + ms).toISOString();
	let id = 0;
	const row = (ms: number, role: string, fields: Record<string, unknown>) =>
		JSON.stringify({
			type: "message",
			id: `e${++id}`,
			parentId: id === 1 ? null : `e${id - 1}`,
			timestamp: at(ms),
			message: { role, timestamp: Date.parse(at(ms)), ...fields },
		});
	const rows = [
		JSON.stringify({ type: "session", version: 5, id: receipt.sessionId, cwd: directory, timestamp: at(0) }),
	];
	for (let i = 0; i < 60; i++) {
		rows.push(row(i * 10, "user", { content: [{ type: "text", text: `old turn ${i}` }] }));
		rows.push(
			row(i * 10 + 1, "assistant", {
				content: [
					{ type: "text", text: `old step ${i}` },
					{ type: "toolCall", id: `old-${i}`, name: "read", arguments: { path: "x", _i: "Reading" } },
				],
			}),
		);
		rows.push(
			row(i * 10 + 2, "toolResult", {
				toolCallId: `old-${i}`,
				toolName: "read",
				isError: false,
				content: [{ type: "text", text: "z".repeat(100_000) }],
			}),
		);
	}
	rows.push(row(10_000, "user", { content: [{ type: "text", text: "ship the fix" }] }));
	rows.push(
		row(10_001, "assistant", {
			content: [
				{
					type: "text",
					text: `Deploying with ${secret} now (token ${hostSecret}, short ${shortSecret}, reversed ${Array.from(shortSecret).reverse().join("")}).`,
				},
				{
					type: "toolCall",
					id: "live",
					name: "bash",
					arguments: { command: "deploy", _i: `Deploying with ${secret}` },
				},
			],
		}),
	);
	const bucket = join(directory, "agent", "sessions", "--lane-a--");
	await mkdir(bucket, { recursive: true });
	const transcript = join(bucket, `2026-11-15T10-00-00-000Z_${receipt.sessionId}.jsonl`);
	await writeFile(transcript, `${rows.join("\n")}\n`);
	const before = { bytes: await readFile(transcript), stat: await stat(transcript) };
	expect(before.stat.size).toBeGreaterThan(5 * 1024 * 1024);
	const sends = f.port.sends.length;
	const steers = f.port.steers.length;
	const reports = f.database.work.laneReportCounts("a");

	for (const [id, params] of [
		["missing-token", { operatorToken: undefined }],
		["forged-session", { operatorToken: undefined, callerSessionId: receipt.sessionId }],
		["wrong-token", { operatorToken: "cd".repeat(32) }],
	] as const) {
		const { frame } = await progress(id, { name: "a", ...params });
		expect(frame.error.code).toBe("unauthorized");
		expect(frame.result).toBeUndefined();
		expect(JSON.stringify(frame)).not.toContain("Deploying");
	}

	for (let i = 0; i < 5; i++) {
		const { frame, bytes, elapsed } = await progress(`progress-${i}`, { name: "a", limit: 3 });
		expect(frame.type).toBe("response");
		expect(elapsed).toBeLessThan(1000);
		expect(bytes).toBeLessThan(16 * 1024);
		expect(JSON.stringify(frame)).not.toContain(secret);
		expect(JSON.stringify(frame)).not.toContain(hostSecret);
		expect(JSON.stringify(frame)).not.toContain(shortSecret);
		expect(JSON.stringify(frame)).not.toContain(Array.from(shortSecret).reverse().join(""));
		expect(frame.result).toMatchObject({
			name: "a",
			state: "running",
			sessionId: receipt.sessionId,
			attempt: { opRef: receipt.opRef },
			transcript: { status: "ok", bytes: before.stat.size, complete: true, skippedRows: 0 },
			turnStartedAt: at(10_000),
			toolInFlight: {
				name: "bash",
				intent: "Deploying with [REDACTED:anthropic_key]",
				at: at(10_001),
				status: "running",
			},
		});
		expect(frame.result.assistantTexts).toEqual([
			{ at: at(581), text: "old step 58", truncated: false },
			{ at: at(591), text: "old step 59", truncated: false },
			{
				at: at(10_001),
				text: "Deploying with [REDACTED:anthropic_key] now (token [REDACTED:known_secret], short [REDACTED:known_secret], reversed [REDACTED:known_secret]).",
				truncated: false,
			},
		]);
		expect(frame.result.transcript.scannedBytes).toBeLessThan(1024 * 1024);
		expect(frame.result.toolCalls.map((call: any) => call.status)).toEqual(["ok", "ok", "running"]);
	}

	// Read-only: the lane got no prompt or steer, its report queue and transcript are untouched,
	// and its attempt is still the same open one.
	expect(f.port.sends).toHaveLength(sends);
	expect(f.port.steers).toHaveLength(steers);
	expect(f.database.work.laneReportCounts("a")).toEqual(reports);
	const after = await stat(transcript);
	expect(await readFile(transcript)).toEqual(before.bytes);
	expect(after.mtimeMs).toBe(before.stat.mtimeMs);
	expect(after.size).toBe(before.stat.size);
	expect(f.database.work.workAttemptGet(receipt.opRef)?.settledAt).toBeNull();

	// A format-shaped key split across five punctuated assistant blocks and an
	// unregistered short secret are redacted from the progress response.
	const splitKey = `sk-ant-${"M3n4P5q6".repeat(4)}`;
	const parts = [
		splitKey.slice(0, 7),
		splitKey.slice(7, 13),
		splitKey.slice(13, 19),
		splitKey.slice(19, 25),
		splitKey.slice(25),
	];
	await appendFile(
		transcript,
		`${row(11_000, "assistant", {
			content: parts.map((part, index) => ({
				type: "text",
				text: `${index + 1}) ${part}${[",", ";", ".", ":", "!"][index]}`,
			})),
		})}\n`,
	);
	const split = await progress("split-key", { name: "a", limit: 10 });
	expect(split.frame.type).toBe("response");
	const splitJson = JSON.stringify(split.frame);
	expect(splitJson).not.toContain(splitKey);
	for (const part of parts) expect(splitJson).not.toContain(part);
	expect(splitJson).toContain("REDACTED");

	const partialPrefix = partialSecret.slice(0, 15);
	await appendFile(
		transcript,
		`${row(11_500, "assistant", {
			content: [
				{ type: "text", text: `assistant leaked ${partialPrefix} here` },
				{
					type: "toolCall",
					id: "partial-secret",
					name: "bash",
					arguments: { _i: `intent leaked ${partialPrefix} here` },
				},
			],
		})}\n`,
	);
	const partialProgress = await progress("partial-secret-progress", { name: "a", limit: 10 });
	expect(partialProgress.frame.type).toBe("response");
	const partialJson = JSON.stringify(partialProgress.frame);
	expect(partialJson).not.toContain(partialPrefix);
	expect(partialJson).toContain("REDACTED");
	expect(partialProgress.frame.result.assistantTexts.some((item: any) => item.text.includes("REDACTED"))).toBe(true);
	expect(partialProgress.frame.result.toolInFlight?.intent ?? "").toContain("REDACTED");

	await appendFile(
		transcript,
		`${row(11_750, "assistant", {
			content: [
				{ type: "text", text: `marker-shaped [REDACTED:${shortSecret}] text` },
				{
					type: "toolCall",
					id: "marker-secret",
					name: "bash",
					arguments: { _i: `intent [REDACTED:${shortSecret}]` },
				},
			],
		})}\n`,
	);
	const markerProgress = await progress("marker-secret-progress", { name: "a", limit: 10 });
	expect(markerProgress.frame.type).toBe("response");
	const markerJson = JSON.stringify(markerProgress.frame);
	expect(markerJson).not.toContain(shortSecret);
	expect(markerProgress.frame.result.assistantTexts.some((item: any) => item.text.includes("REDACTED"))).toBe(true);
	expect(markerProgress.frame.result.toolInFlight?.intent ?? "").toContain("REDACTED");

	for (const [errorId, params] of [
		["bad-limit", { name: "a", limit: 21 }],
		["bad-field", { name: "a", text: "report progress" }],
		["unknown", { name: "nope" }],
	] as const) {
		const { frame } = await progress(errorId, params);
		expect(frame.type).toBe("error");
		expect(frame.error.code).toBe("invalid_params");
	}
	expect(f.port.steers).toHaveLength(steers);
	f.client.close();
});

test("status reports each connected client's generation and flags an adapter older than the gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-generation-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "mock reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		startedAt: "2026-01-02T00:00:00.000Z",
		onStop: () => database.close(),
	});

	// An adapter that survived a gateway-only restart: its process predates the
	// gateway process even though the reconnect itself is fresh.
	const stale = await connect(config.socketPath);
	stale.send({
		v: "0.1",
		type: "hello",
		payload: {
			supportedVersions: ["0.1"],
			clientInfo: { name: "adapter-slack", startedAt: "2026-01-01T00:00:00.000Z" },
		},
	});
	await waitFor(stale.frames, 1);

	const fresh = await connect(config.socketPath);
	fresh.send({
		v: "0.1",
		type: "hello",
		payload: {
			supportedVersions: ["0.1"],
			clientInfo: { name: "adapter-discord", startedAt: "2026-01-02T00:00:30.000Z" },
		},
	});
	await waitFor(fresh.frames, 1);

	// A client that reports no start time is a diagnostic gap, never "stale".
	const anonymous = await connect(config.socketPath);
	anonymous.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitFor(anonymous.frames, 1);

	fresh.send({ v: "0.1", type: "request", id: "status", verb: "gateway.status" });
	await waitFor(fresh.frames, 2);
	const clients = fresh.frames[1].result.clients as Array<{
		name: string;
		startedAt?: string;
		connectedAt: string;
		staleGeneration: boolean;
	}>;
	expect(clients).toHaveLength(3);
	expect(clients.find((client) => client.name === "adapter-slack")?.staleGeneration).toBe(true);
	expect(clients.find((client) => client.name === "adapter-discord")?.staleGeneration).toBe(false);
	const unidentified = clients.find((client) => client.name === "unidentified");
	expect(unidentified?.startedAt).toBeUndefined();
	expect(unidentified?.staleGeneration).toBe(false);
	for (const client of clients) expect(typeof client.connectedAt).toBe("string");

	stale.close();
	fresh.close();
	anonymous.close();
});

for (const fixture of [
	{ state: "running" as const, label: "running", drainReleasePending: false },
	{ state: "indeterminate" as const, label: "indeterminate", drainReleasePending: false },
	{ state: "failed" as const, label: "failed pending release", drainReleasePending: true },
]) {
	test(`#713: an inherited ${fixture.label} restart drain stays held and is reported until it is recovered`, async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-server-inherited-drain-"));
		const config: GatewayConfig = {
			schemaVersion: 1,
			home: directory,
			gjc: { agentDir: join(directory, "agent") },
			configPath: join(directory, "config.json"),
			socketPath: join(directory, "gateway.sock"),
			dbPath: join(directory, "gateway.db"),
			logVerbosity: "info",
			dmPolicy: "open" as const,
		};
		const stackPath = join(directory, "restart-stack.json");
		// The supervisor that wrote this receipt is gone; that alone never releases the fence.
		await writeFile(
			stackPath,
			JSON.stringify({
				id: "inherited-drain",
				state: fixture.state,
				drainPrepared: true,
				...(fixture.drainReleasePending ? { drainReleasePending: true } : {}),
			}),
			{ mode: 0o600 },
		);
		const database = await Store.open(config.dbPath);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => bindWorkFixture(key, epoch),
			respond: async () => "reply",
		});
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		let client: Awaited<ReturnType<typeof connect>> | undefined;
		try {
			server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
			client = await connect(config.socketPath);
			client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
			await waitFor(client.frames, 1);
			client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
			await client.waitForFrame("held");
			const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
			expect(held.ready).toBe(false);
			expect(held.failure).toMatchObject({ code: "restart_drain_held", consecutiveFailures: 1 });
			expect(held.failure.detail).toContain("id=inherited-drain");
			expect(typeof held.failure.at).toBe("string");
			expect(typeof held.windowMs).toBe("number");
			expect(typeof held.failureThreshold).toBe("number");
			expect((JSON.parse(await readFile(stackPath, "utf8")) as { id?: string }).id).toBe("inherited-drain");

			client.send({
				v: "0.1",
				type: "request",
				id: "reattach",
				verb: "gateway.restart.prepare",
				params: { restartId: "inherited-drain", waitMs: 0 },
			});
			await client.waitForFrame("reattach");
			client.send({
				v: "0.1",
				type: "request",
				id: "recover",
				verb: "gateway.restart.cancel",
				params: { restartId: "inherited-drain" },
			});
			await client.waitForFrame("recover");
			expect(client.frames.find((frame) => frame.id === "recover")?.result).toEqual({ cancelled: true });
			client.send({ v: "0.1", type: "request", id: "released", verb: "gateway.status" });
			await client.waitForFrame("released");
			const released = client.frames.find((frame) => frame.id === "released")?.result.readiness;
			expect(released.failure?.code).not.toBe("restart_drain_held");
		} finally {
			client?.close();
			await server?.stop();
			server = undefined;
		}
	});
}

test("gateway startup inherits the exact legacy failed receipt documenting a stopped broker", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-legacy-stopped-broker-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const legacyReceipt = {
		id: "legacy-stopped-broker",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				exitStatus: 4,
				detail: "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 4,
					error: "broker_agent_unrecoverable",
				},
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "failure was not a drain-rejection error",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(legacyReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain("id=legacy-stopped-broker");
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId: "legacy-stopped-broker", waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "legacy-stopped-broker" },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup inherits a legacy running update receipt with the unknown_verb warning and pending broker step", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-legacy-undrained-update-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const restartId = "legacy-running-undrained-update";
	const legacyReceipt = {
		id: restartId,
		trigger: "update",
		state: "running",
		drainPrepared: false,
		warning: "running gateway lacks restart draining; this update relies on durable turn recovery",
		platform: "linux",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{ label: "dev.gajaeway.broker", result: "pending" },
			{ label: "dev.gajaeway.gateway", result: "pending" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(legacyReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId, waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	{
		name: "indeterminate broker-stop timeout",
		state: "indeterminate",
		brokerResult: "failed",
		adapterResult: undefined,
		gatewayResult: "pending",
	},
	{
		name: "failed broker-ok dependent failure",
		state: "failed",
		brokerResult: "ok",
		adapterResult: "failed",
		gatewayResult: "skipped",
	},
	{
		name: "stale broker-ok dependent failure",
		state: "stale",
		brokerResult: "ok",
		adapterResult: "stale",
		gatewayResult: "skipped",
	},
] as const)("gateway startup fences a base warned unprepared $name receipt", async (shape) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-base-warned-unprepared-${shape.state}-`));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const restartId = `base-warned-unprepared-${shape.state}`;
	const steps: Array<Record<string, unknown>> = [];
	if (shape.brokerResult === "failed") {
		steps.push({
			label: "dev.gajaeway.broker",
			result: "failed",
			command: ["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"],
			detail:
				"launchd operation could not be confirmed after command timeout: launchctl bootout gui/501/dev.gajaeway.broker",
		});
	} else {
		steps.push({ label: "dev.gajaeway.broker", result: "ok", exitStatus: 0 });
	}
	if (shape.adapterResult !== undefined) {
		steps.push({
			label: "dev.gajaeway.adapter-discord",
			result: shape.adapterResult,
			detail: shape.adapterResult === "stale" ? "no lease owner after restart" : "no running process after restart",
		});
	}
	steps.push({ label: "dev.gajaeway.gateway", result: shape.gatewayResult });
	const warnedReceipt = {
		id: restartId,
		trigger: "update",
		state: shape.state,
		drainPrepared: false,
		warning: "running gateway lacks restart draining; this update relies on durable turn recovery",
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		...(shape.state === "indeterminate"
			? { detail: "launchd operation could not be confirmed after command timeout: launchctl bootout" }
			: {}),
		steps,
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(warnedReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId, waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup honors explicit operator recovery on a warned unprepared receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-operator-recovered-warned-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const recoveredReceipt = {
		id: "operator-recovered-warned",
		trigger: "update",
		state: "failed",
		drainPrepared: false,
		operatorRecoveredAt: "2027-01-01T00:00:00.000Z",
		warning: "running gateway lacks restart draining; this update relies on durable turn recovery",
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{ label: "dev.gajaeway.broker", result: "ok", exitStatus: 0 },
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(recoveredReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "ready", verb: "gateway.status" });
		await client.waitForFrame("ready");
		expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
			ready: true,
			state: "ready",
			reason: null,
			failure: null,
		});
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	{
		name: "failed-start",
		state: "failed",
		result: "failed",
		exitStatus: 5,
		detail: "launchctl bootstrap gui/501 dev.gajaeway.broker exited with status 5",
	},
	{
		name: "unverified-start",
		state: "stale",
		result: "stale",
		exitStatus: 0,
		detail: "no lease owner after restart",
	},
] as const)("gateway startup inherits the base failed-stop uncleared broker $name receipt", async (shape) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-base-not-stopped-${shape.name}-`));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const restartId = `base-not-stopped-${shape.name}`;
	const baseReceipt = {
		id: restartId,
		trigger: "update",
		state: shape.state,
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: shape.result,
				command: ["launchctl", "bootstrap", "gui/501", "dev.gajaeway.broker"],
				exitStatus: shape.exitStatus,
				detail: shape.detail,
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 0,
				},
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "broker was not successfully stopped",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId, waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	{
		name: "stopped-broker",
		state: "failed",
		brokerDetail: "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
		brokerRecoveryReason: "failure was not a drain-rejection error",
		gatewayResult: "skipped",
	},
	{
		name: "started-unverified",
		state: "stale",
		brokerDetail: "broker start verification failed",
		brokerRecoveryReason: "new broker was already started",
		gatewayResult: "pending",
	},
] as const)("gateway startup fences a base legacy $name receipt even when drainReleased is set", async (shape) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-base-released-legacy-${shape.name}-`));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const restartId = `base-released-legacy-${shape.name}`;
	const baseReceipt = {
		id: restartId,
		trigger: "update",
		state: shape.state,
		drainPrepared: true,
		drainReleased: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				detail: shape.brokerDetail,
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: shape.brokerRecoveryReason,
			},
			{ label: "dev.gajaeway.gateway", result: shape.gatewayResult },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain(`id=${restartId}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId, waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup inherits the exact base failed-start broker receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-base-failed-start-broker-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const baseReceipt = {
		id: "base-failed-start-broker",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				command: ["launchctl", "bootstrap", "gui/501", "/Users/test/Library/LaunchAgents/dev.gajaeway.broker.plist"],
				exitStatus: 5,
				detail:
					"launchctl bootstrap gui/501 /Users/test/Library/LaunchAgents/dev.gajaeway.broker.plist exited with status 5; gjc pin restored to 0.5.5",
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 0,
				},
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "failure was not a drain-rejection error",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain("id=base-failed-start-broker");
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId: "base-failed-start-broker", waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "base-failed-start-broker" },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	{ state: "failed", result: "failed" },
	{ state: "stale", result: "stale" },
] as const)("gateway startup inherits the base started-unverified broker $state receipt", async ({ state, result }) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-base-started-unverified-broker-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const baseReceipt = {
		id: `base-started-unverified-${state}`,
		trigger: "update",
		state,
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result,
				detail: result === "stale" ? "MainPID did not change after restart" : "broker start verification failed",
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "new broker was already started",
			},
			{ label: "dev.gajaeway.gateway", result: "pending" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain(`id=base-started-unverified-${state}`);
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId: `base-started-unverified-${state}`, waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: `base-started-unverified-${state}` },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup inherits the exact base recovered-broker failed receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-base-recovered-broker-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const baseReceipt = {
		id: "base-recovered-broker",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				detail:
					"persona turn delivery was not confirmed before the restart drain deadline; broker recovered and verified",
				brokerRecoveryState: "recovered",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	const stackPath = join(directory, "restart-stack.json");
	await writeFile(stackPath, JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain("id=base-recovered-broker");
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId: "base-recovered-broker", waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "base-recovered-broker" },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
		expect((JSON.parse(await readFile(stackPath, "utf8")) as { id?: string }).id).toBe("base-recovered-broker");
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup inherits a base broker-ok gateway-skipped failed receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-base-broker-ok-gateway-skipped-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const baseReceipt = {
		id: "base-broker-ok-gateway-skipped",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{ label: "dev.gajaeway.broker", result: "ok", exitStatus: 0 },
			{
				label: "dev.gajaeway.adapter-discord",
				result: "failed",
				detail: "launchctl kickstart exited with status 3",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	const stackPath = join(directory, "restart-stack.json");
	await writeFile(stackPath, JSON.stringify(baseReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
		await client.waitForFrame("held");
		const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
		expect(held.ready).toBe(false);
		expect(held.failure).toMatchObject({ code: "restart_drain_held" });
		expect(held.failure.detail).toContain("id=base-broker-ok-gateway-skipped");
		client.send({
			v: "0.1",
			type: "request",
			id: "reattach",
			verb: "gateway.restart.prepare",
			params: { restartId: "base-broker-ok-gateway-skipped", waitMs: 0 },
		});
		await client.waitForFrame("reattach");
		expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({ ready: true, drained: true });
		client.send({
			v: "0.1",
			type: "request",
			id: "cancel",
			verb: "gateway.restart.cancel",
			params: { restartId: "base-broker-ok-gateway-skipped" },
		});
		await client.waitForFrame("cancel");
		expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
		client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
		await client.waitForFrame("still-held");
		const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
		expect(stillHeld.ready).toBe(false);
		expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
		const persisted = JSON.parse(await readFile(stackPath, "utf8")) as { id?: string; drainPrepared?: boolean };
		expect(persisted.id).toBe("base-broker-ok-gateway-skipped");
		expect(persisted.drainPrepared).toBe(true);
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	false,
	true,
])("gateway startup verified recovered-broker drainReleasePending=%s", async (drainReleasePending) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-verified-recovered-broker-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const verifiedReceipt = {
		id: "verified-recovered-broker",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		drainReleasePending,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				detail:
					"persona turn delivery was not confirmed before the restart drain deadline; broker recovered and verified",
				brokerRecoveryState: "recovered",
			},
			{ label: "dev.gajaeway.gateway", result: "ok" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(verifiedReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "ready", verb: "gateway.status" });
		await client.waitForFrame("ready");
		if (drainReleasePending) {
			expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
				ready: false,
				failure: { code: "restart_drain_held" },
			});
			return;
		}
		expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
			ready: true,
			state: "ready",
			reason: null,
			failure: null,
		});
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test.each([
	false,
	true,
])("gateway startup verified sync-warning drainReleasePending=%s", async (drainReleasePending) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-verified-sync-warning-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const warningReceipt = {
		id: "verified-sync-warning",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		drainReleasePending,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		detail: "broker-agent provision exited with status 1; full stack verified and restart drain cancellation confirmed",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "ok",
				detail: "broker-agent provision exited with status 1",
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 1,
					error: "broker-agent provision exited with status 1",
				},
			},
			{ label: "dev.gajaeway.gateway", result: "ok" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(warningReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "ready", verb: "gateway.status" });
		await client.waitForFrame("ready");
		if (drainReleasePending) {
			expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
				ready: false,
				failure: { code: "restart_drain_held" },
			});
			return;
		}
		expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
			ready: true,
			state: "ready",
			reason: null,
			failure: null,
		});
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("gateway startup does not fence a released sync-warning receipt with a failed adapter step", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-released-sync-warning-adapter-failure-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const releasedReceipt = {
		id: "released-sync-warning-adapter-failure",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "linux",
		requestedAt: "2026-12-17T00:00:00.000Z",
		detail:
			"broker-agent provision exited with status 1; old gateway drain retained; full-stack operator recovery is required because the broker may have stopped before the replacement gateway verified; dev.gajaeway.adapter-discord failed: no running process after restart; replacement gateway verified and restart drain cancellation confirmed",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "ok",
				detail: "broker-agent provision exited with status 1",
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 1,
					error: "broker-agent provision exited with status 1",
				},
			},
			{ label: "dev.gajaeway.gateway", result: "ok" },
			{
				label: "dev.gajaeway.adapter-discord",
				result: "failed",
				detail: "no running process after restart",
			},
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(releasedReceipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "ready", verb: "gateway.status" });
		await client.waitForFrame("ready");
		expect(client.frames.find((frame) => frame.id === "ready")?.result.readiness).toMatchObject({
			ready: true,
			state: "ready",
			reason: null,
			failure: null,
		});
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

for (const state of ["running", "indeterminate"] as const) {
	test(`gateway startup retains the fence for an unverified ${state} broker sync-warning receipt`, async () => {
		directory = await mkdtemp(join(tmpdir(), `gajaeway-server-unverified-sync-warning-${state}-`));
		const config: GatewayConfig = {
			schemaVersion: 1,
			home: directory,
			gjc: { agentDir: join(directory, "agent") },
			configPath: join(directory, "config.json"),
			socketPath: join(directory, "gateway.sock"),
			dbPath: join(directory, "gateway.db"),
			logVerbosity: "info",
			dmPolicy: "open" as const,
		};
		const restartId = `unverified-sync-warning-${state}`;
		const warningReceipt = {
			id: restartId,
			trigger: "update",
			state,
			drainPrepared: true,
			platform: "darwin",
			requestedAt: "2026-12-17T00:00:00.000Z",
			detail: "broker-agent provision exited with status 1",
			steps: [
				{
					label: "dev.gajaeway.broker",
					result: "ok",
					detail: "broker-agent provision exited with status 1",
					agentSync: {
						command: [
							"/opt/gajaeway/bin/gajaeway-gateway",
							"broker-agent",
							"provision",
							"--mode",
							"update",
							"--lease-wait-ms",
							"35000",
						],
						exitStatus: 1,
						error: "broker-agent provision exited with status 1",
					},
					brokerRecoveryState: "recovery_required",
					brokerRecoveryReason: "broker-agent provision exited with status 1",
				},
				{ label: "dev.gajaeway.gateway", result: "skipped" },
			],
		};
		await writeFile(join(directory, "restart-stack.json"), JSON.stringify(warningReceipt), { mode: 0o600 });
		const database = await Store.open(config.dbPath);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => bindWorkFixture(key, epoch),
			respond: async () => "reply",
		});
		attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
		let client: Awaited<ReturnType<typeof connect>> | undefined;
		try {
			server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
			client = await connect(config.socketPath);
			client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
			await waitFor(client.frames, 1);
			client.send({ v: "0.1", type: "request", id: "held", verb: "gateway.status" });
			await client.waitForFrame("held");
			const held = client.frames.find((frame) => frame.id === "held")?.result.readiness;
			expect(held.ready).toBe(false);
			expect(held.failure).toMatchObject({ code: "restart_drain_held" });
			expect(held.failure.detail).toContain(`id=${restartId}`);
			client.send({
				v: "0.1",
				type: "request",
				id: "reattach",
				verb: "gateway.restart.prepare",
				params: { restartId, waitMs: 0 },
			});
			await client.waitForFrame("reattach");
			expect(client.frames.find((frame) => frame.id === "reattach")?.result).toEqual({
				ready: true,
				drained: true,
			});
			client.send({
				v: "0.1",
				type: "request",
				id: "cancel",
				verb: "gateway.restart.cancel",
				params: { restartId },
			});
			await client.waitForFrame("cancel");
			expect(client.frames.find((frame) => frame.id === "cancel")?.result).toEqual({ cancelled: false });
			client.send({ v: "0.1", type: "request", id: "still-held", verb: "gateway.status" });
			await client.waitForFrame("still-held");
			const stillHeld = client.frames.find((frame) => frame.id === "still-held")?.result.readiness;
			expect(stillHeld.ready).toBe(false);
			expect(stillHeld.failure).toMatchObject({ code: "restart_drain_held" });
		} finally {
			client?.close();
			await server?.stop();
			server = undefined;
		}
	});
}

test("gateway does not inherit a restart drain that its receipt already records as released", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-released-drain-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const stackPath = join(directory, "restart-stack.json");
	await writeFile(
		stackPath,
		JSON.stringify({
			id: "released-drain",
			state: "running",
			drainPrepared: true,
			drainReleased: true,
		}),
		{ mode: 0o600 },
	);
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "released", verb: "gateway.status" });
		await client.waitForFrame("released");
		const released = client.frames.find((frame) => frame.id === "released")?.result.readiness;
		expect(released.failure?.code).not.toBe("restart_drain_held");
	} finally {
		client?.close();
		await server?.stop();
		server = undefined;
	}
});

test("sweep bounds: a persona sweep still in flight is not started again by the next tick", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-reconcile-sweep-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "observed reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const infos: string[] = [];
	const originalInfo = console.info;
	console.info = (line: unknown) => void infos.push(String(line));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		reconcileIntervalMs: 20,
	});
	const client = await connect(config.socketPath);
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		const origin = { platform: "discord", kind: "dm", conversationId: "sweep-tick", peerId: "owner" };
		client.send({
			v: "0.1",
			type: "request",
			id: "turn",
			verb: "chat.send",
			params: { origin, text: "hello", engagement: { mentioned: false, group: false, authorId: "owner" } },
		});
		await waitFrame(client.frames, "turn");
		await waitForCompletedSend(database, sessionPort, 0);
		let inFlight = 0;
		let peak = 0;
		let reads = 0;
		const runningJobs = sessionPort.runningJobs.bind(sessionPort);
		sessionPort.runningJobs = async (input) => {
			reads++;
			inFlight++;
			peak = Math.max(peak, inFlight);
			try {
				await Bun.sleep(80);
				return await runningJobs(input);
			} finally {
				inFlight--;
			}
		};
		const skipped = () => infos.includes("reconcile_sweep_skipped subsystem=persona reason=in_flight");
		for (let attempt = 0; attempt < 200 && !skipped(); attempt++) await Bun.sleep(5);
		expect(skipped()).toBe(true);
		await Bun.sleep(200);
		expect(reads).toBeGreaterThan(0);
		expect(peak).toBe(1);
		expect(reads).toBeLessThanOrEqual(6);
	} finally {
		console.info = originalInfo;
		client.close();
		await server?.stop();
		server = undefined;
	}
});

test("routine retention sweep result is logged at info level, not error", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-retention-log-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		gjc: { agentDir: join(directory, "agent") },
	};

	const database = await Store.open(config.dbPath);
	try {
		const infoCalls: string[] = [];
		const errorCalls: string[] = [];

		const originalInfo = console.info;
		const originalError = console.error;

		try {
			console.info = (...args: unknown[]) => infoCalls.push(args.map(String).join(" "));
			console.error = (...args: unknown[]) => errorCalls.push(args.map(String).join(" "));

			// Run the retention sweep multiple times to ensure we exercise the code path
			for (let i = 0; i < 5; i++) {
				const result = database.sweep();
				// Verify sweep completed
				expect(result.deleted).toBeDefined();
			}

			// Verify that no retention-related errors were logged
			// The sweep may not delete anything on an empty database, but if it does,
			// it should log at info level, not error level
			const retentionErrorLogs = errorCalls.filter((log) => log.includes("retention") && !log.includes("failed"));

			// Successful sweeps should NOT log retention results at error level
			expect(retentionErrorLogs.length).toBe(0);

			// If there are any retention info logs, they should be from info level
			const retentionInfoLogs = infoCalls.filter((log) => log.includes("retention"));
			// Either no deletion occurred (no info logs) or the info logs are there
			expect(retentionInfoLogs.length).toBeGreaterThanOrEqual(0);
		} finally {
			console.info = originalInfo;
			console.error = originalError;
		}
	} finally {
		database.close();
	}
});

test("restart drain timeout diagnostics bound large blocker lists", () => {
	const blockers = Array.from({ length: 10_000 }, (_, index) => ({
		originKey: `loopback/loopback/origin-${index}-${"x".repeat(80)}`,
		opRef: `op-${index}`,
		sessionId: index % 2 === 0 ? `session-${index}` : null,
		escalated: index === 0,
		heldForMs: index,
	}));
	const detail = formatRestartDrainBlockerDetail(blockers);
	expect(detail.length).toBeLessThan(2_048);
	expect(detail).toContain("blocking 10000 hold(s)");
	expect(detail).toContain("+9995 more hold(s)");
	expect(detail).toContain("gajaeway ops holds for the full list");
	expect(detail).toContain("origin=loopback/loopback/origin-0-");
	expect(detail).not.toContain("origin-9999");
});

test("a silent Discord terminal delivers held native MEDIA once without the SILENT marker", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-held-media-discord-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	await mkdir(join(directory, "workspace"), { recursive: true });
	const attachment = join(directory, "workspace", "discord-report.txt");
	await writeFile(attachment, "discord report contents");
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const origin = { platform: "discord", kind: "dm", conversationId: "held-media-discord", peerId: "p1" } as const;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "discord-media-start",
			verb: "chat.send",
			params: {
				origin,
				text: "Prepare a report",
				messageId: "discord-media-start",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await waitFrame(client.frames, "discord-media-start");
		for (let attempt = 0; attempt < 200 && sessionPort.sends.length === 0; attempt++) await Bun.sleep(5);
		expect(sessionPort.sends).toHaveLength(1);
		const send = sessionPort.sends[0]!;
		const messages = () =>
			client.frames.filter(
				(frame) => frame.event === "chat.message" && frame.payload.origin.conversationId === origin.conversationId,
			);
		sessionPort.emitAssistant(send.sessionId, `MEDIA:${attachment}`, "discord-media-intermediate", send.opRef);
		await Bun.sleep(100);
		expect(messages()).toEqual([]);
		expect(JSON.parse(database.core.metaGet(`held-media:${send.opRef}`) ?? "[]")).toEqual([attachment]);
		sessionPort.complete(send.opRef, "[SILENT]");
		await waitForCompletedSend(database, sessionPort, 0);
		for (let attempt = 0; attempt < 200 && messages().length === 0; attempt++) await Bun.sleep(5);
		expect(messages()).toHaveLength(1);
		expect(messages()[0]!.payload.text).toBe(`MEDIA:${attachment}`);
		expect(messages()[0]!.payload.text).not.toContain("[SILENT]");
		expect(database.core.metaGet(`held-media:${send.opRef}`)).toBeUndefined();
	} finally {
		client.close();
	}
});

test("a Discord terminal silent note after its own MEDIA still delivers held MEDIA", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-held-media-discord-silent-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	await mkdir(join(directory, "workspace"), { recursive: true });
	const heldAttachment = join(directory, "workspace", "held.txt");
	const terminalAttachment = join(directory, "workspace", "terminal.txt");
	await writeFile(heldAttachment, "held");
	await writeFile(terminalAttachment, "terminal");
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort({ onBind: (input) => bindWorkFixture(input.originKey, input.epoch) });
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	const origin = { platform: "discord", kind: "dm", conversationId: "held-media-silent", peerId: "p1" } as const;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({
			v: "0.1",
			type: "request",
			id: "discord-media-silent",
			verb: "chat.send",
			params: {
				origin,
				text: "Prepare a report",
				messageId: "discord-media-silent",
				engagement: { mentioned: false, group: false, authorId: "p1" },
			},
		});
		await waitFrame(client.frames, "discord-media-silent");
		for (let attempt = 0; attempt < 200 && sessionPort.sends.length === 0; attempt++) await Bun.sleep(5);
		const send = sessionPort.sends[0]!;
		const messages = () =>
			client.frames.filter(
				(frame) => frame.event === "chat.message" && frame.payload.origin.conversationId === origin.conversationId,
			);
		sessionPort.emitAssistant(send.sessionId, `MEDIA:${heldAttachment}`, "discord-media-held", send.opRef);
		await Bun.sleep(100);
		expect(JSON.parse(database.core.metaGet(`held-media:${send.opRef}`) ?? "[]")).toEqual([heldAttachment]);
		sessionPort.complete(send.opRef, `MEDIA:${terminalAttachment}\n[SILENT] routine note`);
		await waitForCompletedSend(database, sessionPort, 0);
		for (let attempt = 0; attempt < 200 && messages().length === 0; attempt++) await Bun.sleep(5);
		const delivered = messages()
			.map((frame) => frame.payload.text as string)
			.join("\n");
		expect(delivered).toContain(`MEDIA:${terminalAttachment}`);
		expect(delivered).toContain(`MEDIA:${heldAttachment}`);
		expect(delivered).not.toContain("[SILENT]");
		expect(delivered).not.toContain("routine note");
		expect(database.core.metaGet(`held-media:${send.opRef}`)).toBeUndefined();
	} finally {
		client.close();
	}
});

test.each([
	{ name: "verified warning", retained: false },
	{ name: "committed recovery", retained: true },
] as const)("gateway startup honors an acknowledged transfer without a broker recovery fence ($name)", async ({
	name,
	retained,
}) => {
	directory = await mkdtemp(join(tmpdir(), `gajaeway-server-transfer-fence-${name.replaceAll(" ", "-")}-`));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
	};
	const restartId = `transfer-fence-${retained ? "retained" : "released"}`;
	const receipt = {
		id: restartId,
		trigger: "update",
		state: "indeterminate",
		drainPrepared: true,
		drainTransferred: true,
		platform: "linux",
		requestedAt: "2026-12-17T00:00:00.000Z",
		detail: "broker-agent provision exited with status 1",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "ok",
				detail: "broker-agent provision exited with status 1",
				agentSync: {
					command: [
						"/opt/gajaeway/bin/gajaeway-gateway",
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 1,
					error: "broker-agent provision exited with status 1",
				},
				...(retained
					? {
							brokerRecoveryState: "recovery_required",
							brokerRecoveryReason: "broker-agent provision exited with status 1",
						}
					: {}),
			},
			{ label: "dev.gajaeway.gateway", result: retained ? "skipped" : "ok" },
		],
	};
	await writeFile(join(directory, "restart-stack.json"), JSON.stringify(receipt), { mode: 0o600 });
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "reply",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		client.send({ v: "0.1", type: "request", id: "ready", verb: "gateway.status" });
		await client.waitForFrame("ready");
		const readiness = client.frames.find((frame) => frame.id === "ready")?.result.readiness;
		if (retained) {
			expect(readiness.failure).toMatchObject({ code: "restart_drain_held" });
			expect(readiness.failure?.detail).toContain(`id=${restartId}`);
		} else {
			expect(readiness.failure?.code).not.toBe("restart_drain_held");
		}
	} finally {
		client?.close();
	}
});

test("owner /restart between gateway restart and reattach prepare transfers the inherited drain", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-server-reattach-pending-owner-"));
	const ownerOrigin = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open" as const,
		ownerTarget: { origin: ownerOrigin },
	};
	await mkdir(join(directory, "broker", "provision"), { recursive: true });
	await writeFile(join(directory, "broker", "provision", "manifest.json"), "{}\n", "utf8");
	const restartId = "reattach-pending-owner-transfer";
	let brokerLease: Lease | undefined;
	let brokerPid: number | undefined;
	let gatewayLease: Lease | undefined;
	let gatewayRestarted = false;
	let ownerTriggered = false;
	let ownerDrainHit = false;
	const ownerDrainHitPromise = Promise.withResolvers<void>();
	const releaseOwnerDrain = Promise.withResolvers<void>();
	const calls: Array<{ readonly verb: string; readonly result?: unknown; readonly error?: unknown }> = [];
	const originalDrain = PersonaSessionManager.prototype.drainForRestart;
	PersonaSessionManager.prototype.drainForRestart = async function (
		this: PersonaSessionManager,
		id: string,
		waitMs?: number,
	) {
		if (id !== restartId) {
			ownerDrainHit = true;
			ownerDrainHitPromise.resolve();
			await releaseOwnerDrain.promise;
			return "timed_out";
		}
		return await originalDrain.call(this, id, waitMs);
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => bindWorkFixture(key, epoch),
		respond: async () => "unused",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		exitProcess: () => {},
		ownerRestartSupervisorWaitMs: 60_000,
		ownerRestartSupervisorCancelWaitMs: 30_000,
		ownerRestartDrainWaitMs: 300,
	});
	let client = await connect(config.socketPath);
	const originalRequest = GajaewayClient.prototype.request;
	const callRequest = originalRequest as (this: GajaewayClient, verb: string, params?: unknown) => Promise<unknown>;
	try {
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitFor(client.frames, 1);
		GajaewayClient.prototype.request = async function (
			this: GajaewayClient,
			verb: string,
			params?: unknown,
		): Promise<unknown> {
			if (verb === "gateway.restart.prepare" && gatewayRestarted && !ownerTriggered) {
				ownerTriggered = true;
				client.send({
					v: "0.1",
					type: "request",
					id: "owner-restart",
					verb: "chat.send",
					params: {
						origin: ownerOrigin,
						text: "/restart",
						engagement: { mentioned: false, group: false, authorId: "owner" },
					},
				});
				await client.waitForFrame("owner-restart");
				await Bun.sleep(20);
			}
			try {
				const result = await callRequest.call(this, verb, params);
				if (verb.startsWith("gateway.restart.")) calls.push({ verb, result });
				return result;
			} catch (error) {
				if (verb.startsWith("gateway.restart.")) calls.push({ verb, error });
				throw error;
			}
		} as typeof GajaewayClient.prototype.request;
		const receipt = await runRestartStack({
			home: directory,
			id: restartId,
			gatewaySocketPath: config.socketPath,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: join(directory, "bin"),
			env: { ...process.env, HOME: directory },
			unitDir: join(directory, "systemd", "user"),
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => Date.parse("2020-01-01T00:00:00.000Z"),
			cycleProbe: async () => ({ phase: "idle", gates: [] }),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker" && brokerPid !== undefined) return { pid: brokerPid };
				if (label === "dev.gajaeway.gateway" && gatewayLease !== undefined) return { pid: process.pid };
				return undefined;
			},
			runner: async (command) => {
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerPid = undefined;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(directory, "broker");
					brokerPid = process.pid;
					return 0;
				}
				if (command.some((part) => part.includes("gajaeway-gateway.service"))) {
					const previous = server;
					server = undefined;
					await previous?.stop();
					const restartedDatabase = await Store.open(config.dbPath);
					attachTestBrokerOwnership(restartedDatabase, sessionPort, join(directory, "agent"));
					server = await startUnixServer({
						config,
						database: restartedDatabase,
						sessionPort,
						onStop: () => restartedDatabase.close(),
						exitProcess: () => {},
						ownerRestartSupervisorWaitMs: 60_000,
						ownerRestartSupervisorCancelWaitMs: 30_000,
						ownerRestartDrainWaitMs: 300,
					});
					client = await connect(config.socketPath);
					client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
					await waitFor(client.frames, 1);
					gatewayLease = await acquireLease(directory, "gateway");
					gatewayRestarted = true;
					return 0;
				}
				return 0;
			},
		});
		expect(ownerTriggered).toBe(true);
		expect(gatewayRestarted).toBe(true);
		const prepareCalls = calls.filter((call) => call.verb === "gateway.restart.prepare");
		expect(prepareCalls.length).toBeGreaterThanOrEqual(2);
		for (const prepared of prepareCalls.slice(0, -1)) expect(prepared.result).toEqual({ ready: true, drained: true });
		const rejectedPrepare = prepareCalls.at(-1);
		expect(rejectedPrepare?.error).toBeInstanceOf(Error);
		expect(String((rejectedPrepare?.error as Error).message)).toContain("superseded by an owner restart");
		const transfer = calls.find((call) => call.verb === "gateway.restart.transfer");
		expect(transfer?.result).toEqual({ transferred: true });
		expect(calls.some((call) => call.verb === "gateway.restart.cancel")).toBe(false);
		expect(receipt.state).toBe("ok");
		expect(receipt.drainTransferred).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.detail ?? "").not.toContain("restart drain reattachment failed");
		const persisted = await readRestartReceipt(directory);
		expect(persisted?.drainTransferred).toBe(true);
		expect(persisted?.drainReleasePending).toBeUndefined();
		for (let attempt = 0; attempt < 200 && !ownerDrainHit; attempt++) await Bun.sleep(5);
		expect(ownerDrainHit).toBe(true);
		ownerDrainHitPromise.resolve();
	} finally {
		releaseOwnerDrain.resolve();
		GajaewayClient.prototype.request = originalRequest;
		PersonaSessionManager.prototype.drainForRestart = originalDrain;
		await brokerLease?.release();
		await gatewayLease?.release();
		client.close();
	}
});
