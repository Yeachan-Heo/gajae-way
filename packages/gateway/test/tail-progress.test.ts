import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey } from "@gajae-gateway/protocol";
import { LiveReplyTracker } from "../../adapter-slack/src/live-reply";
import { ReconnectingGateway, settleSlackDelivery } from "../../adapter-slack/src/main";
import type { GatewayConfig } from "../src/config";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

async function eventually(predicate: () => boolean, message: string | (() => string)): Promise<void> {
	for (let attempt = 0; attempt < 100; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), typeof message === "function" ? message() : message).toBe(true);
}

test("chat.progress emits periodically from turn start even before tail frames, with real counters from tail", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-tail-progress-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: {
					origin: { platform: "loopback", kind: "loopback", conversationId: "tail" },
					text: "emit progress from turn start",
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		// Heartbeat emits immediately with initial 0,0 counters (no tail yet)
		await eventually(
			() =>
				frames.some(
					(frame) =>
						frame.event === "chat.progress" && frame.payload.toolCalls === 0 && frame.payload.outputTokens === 0,
				),
			"initial heartbeat with 0,0 counters not emitted",
		);

		const send = port.sends[0]!;
		port.emitActivity(send.sessionId, { toolCalls: 2, outputTokens: 42 });
		await eventually(
			() =>
				frames.some(
					(frame) =>
						frame.event === "chat.progress" && frame.payload.toolCalls === 2 && frame.payload.outputTokens === 42,
				),
			"tail activity did not feed chat.progress",
		);
		// A tool starting is announced promptly with what it is, so a reader can
		// tell "alive and running the tests" from "alive".
		port.emitTool(send.sessionId, { toolName: "bash", intent: "Running the tests" });
		await eventually(
			() =>
				frames.some(
					(frame) =>
						frame.event === "chat.progress" &&
						frame.payload.activity?.kind === "tool" &&
						frame.payload.activity?.label === "bash" &&
						frame.payload.activity?.detail === "Running the tests",
				),
			"tool start did not surface as progress activity",
		);
		port.emitToolEnd(send.sessionId, "bash");
		await eventually(
			() => frames.some((frame) => frame.event === "chat.progress" && frame.payload.activity?.kind === "thinking"),
			"tool end did not surface as thinking",
		);
		// One invocation is one tool call: the end frame (and any update) must not
		// count it again. Counters came from the activity frame (2) + one start.
		expect(Math.max(...frames.filter((f) => f.event === "chat.progress").map((f) => f.payload.toolCalls))).toBe(3);
		port.complete(send.opRef, "done");
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("chat.progress without tail frames for >90s still yields periodic progress (keeps adapter stale timer alive)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-heartbeat-long-think-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		// Progress every 10ms for fast test
		progress: { firstAfterMs: 0, intervalMs: 10 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	let turnCompleted = false;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: {
					origin: { platform: "loopback", kind: "loopback", conversationId: "longthink" },
					text: "model is thinking for >90s",
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		// Count new heartbeats after the turn has started.
		const progressFramesBefore = frames.filter((f) => f.event === "chat.progress").length;
		await eventually(
			() => frames.filter((f) => f.event === "chat.progress" && !f.payload.final).length >= progressFramesBefore + 2,
			"multiple periodic heartbeats without tail activity not emitted",
		);
		const progressFramesAfter = frames.filter((f) => f.event === "chat.progress").length;
		// Should have multiple progress frames even without tail activity
		expect(progressFramesAfter).toBeGreaterThan(progressFramesBefore);
		// All should have the same 0,0 counters (no tail frames)
		const heartbeatFrames = frames
			.filter((f) => f.event === "chat.progress" && !f.payload.final)
			.slice(progressFramesBefore);
		for (const frame of heartbeatFrames) {
			expect(frame.payload.toolCalls).toBe(0);
			expect(frame.payload.outputTokens).toBe(0);
		}
		// Now send final to clean up
		const send = port.sends[0]!;
		port.complete(send.opRef, "done");
		turnCompleted = true;
		await eventually(
			() => frames.some((f) => f.event === "chat.progress" && f.payload.final),
			"final progress not emitted",
		);
	} finally {
		const send = port.sends[0];
		if (send && !turnCompleted) port.complete(send.opRef, "done");
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("a started server drives the persona tail stall heartbeat and stops it on shutdown", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-stall-heartbeat-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		stallCheckIntervalMs: 5,
		onStop: () => database.close(),
	});
	try {
		// AC6: the alarm threshold check is a running-server obligation, independent
		// of any generic request polling or inbound traffic.
		await eventually(() => port.stallChecks >= 3, "server never drove the stall heartbeat");
	} finally {
		await server.stop("test complete");
	}
	const afterStop = port.stallChecks;
	await Bun.sleep(30);
	expect(port.stallChecks).toBe(afterStop);
	await rm(home, { recursive: true, force: true });
});

test("red-team G1: chat.progress runs on tail frames only; a turn never issues transcript.list or usage.get", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-tail-progress-nospawn-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	// SessionPort no longer has a progress() member at all; a compile-time
	// guarantee the query path is gone, not merely unused.
	const hasProgress = "progress" in port;
	expect(hasProgress).toBe(false);
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: { origin: { platform: "loopback", kind: "loopback", conversationId: "nospawn" }, text: "go" },
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		const send = port.sends[0]!;
		port.emitActivity(send.sessionId, { toolCalls: 1, outputTokens: 10 });
		await eventually(
			() => frames.some((frame) => frame.event === "chat.progress" && !frame.payload.final),
			"no non-final progress",
		);
		port.complete(send.opRef, "done");
		await eventually(
			() => frames.filter((frame) => frame.event === "chat.progress" && frame.payload.final === true).length === 1,
			"exactly one final progress frame expected",
		);
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("a turn that never announced progress still emits exactly one final chat.progress (adapter's only typing-end signal)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-final-progress-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		// A long first-progress delay: no non-final frame can ever be announced.
		progress: { firstAfterMs: 60_000, intervalMs: 60_000 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: { origin: { platform: "loopback", kind: "loopback", conversationId: "silent" }, text: "hush" },
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		// The model answers with silence: no delivery, no progress ever announced.
		port.complete(port.sends[0]!.opRef, "[SILENT]");
		await eventually(
			() => frames.filter((frame) => frame.event === "chat.progress").length === 1,
			"no final chat.progress after a silent turn",
		);
		const [only] = frames.filter((frame) => frame.event === "chat.progress");
		expect(only.payload.final).toBe(true);
		expect(only.payload.origin.conversationId).toBe("silent");
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("a turn retired by /new emits its final chat.progress and stops heartbeating (live: 'working…' for hours)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-retired-progress-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort({ onBind: ({ epoch }) => `session-${epoch}` });
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		const origin = { platform: "loopback", kind: "loopback", conversationId: "retired" };
		socket.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "turn", verb: "chat.send", params: { origin, text: "long job" } })}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		const send = port.sends[0]!;
		port.emitActivity(send.sessionId, { toolCalls: 1, outputTokens: 10 });
		const progressOf = (turnId: string) =>
			frames.filter((frame) => frame.event === "chat.progress" && frame.payload.turnId === turnId);
		await eventually(
			() => frames.some((frame) => frame.event === "chat.progress" && !frame.payload.final),
			"no heartbeat",
		);
		const turnId = frames.find((frame) => frame.event === "chat.progress").payload.turnId as string;

		socket.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "new", verb: "chat.send", params: { origin, text: "/new" } })}\n`,
		);
		await eventually(
			() => progressOf(turnId).some((frame) => frame.payload.final === true),
			"retired turn never finalised progress",
		);
		const finals = progressOf(turnId).filter((frame) => frame.payload.final === true);
		expect(finals).toHaveLength(1);
		const count = progressOf(turnId).length;
		await Bun.sleep(40);
		expect(progressOf(turnId).length).toBe(count);
		// The retired turn's late output is fenced; its terminal must not re-announce.
		port.complete(send.opRef, "stale");
		await Bun.sleep(40);
		expect(progressOf(turnId).filter((frame) => frame.payload.final === true)).toHaveLength(1);
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("real Slack turn deliveries share the progress turn and fold into a live reply", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-live-turn-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		channels: { "slack:C1": { engagement: "mention-open" } },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },

		onStop: () => database.close(),
	});
	const posts: unknown[][] = [];
	const updates: unknown[][] = [];
	const api = {
		async postMessage(channel: string, text: string, threadTs?: string) {
			posts.push([channel, text, threadTs]);
			return { channel, ts: "9.0" };
		},
		async updateMessage(channel: string, ts: string, text: string) {
			updates.push([channel, ts, text]);
		},
		async addReaction(_channel: string, _ts: string, _name: string) {},
		async removeReaction(_channel: string, _ts: string, _name: string) {},
	};
	const live = new LiveReplyTracker(api);
	const adapter = new ReconnectingGateway(
		config.socketPath,
		api,
		undefined,
		undefined,
		undefined,
		undefined,
		undefined,
		live,
	);
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "observer did not negotiate");
		await adapter.connect();
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: {
					origin: { platform: "slack", kind: "channel", conversationId: "C1" },
					messageId: "C1:1.0",
					text: "investigate",
					engagement: { mentioned: true, group: true, authorId: "U1" },
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		const send = port.sends[0]!;
		port.emitTool(send.sessionId);
		// Mid-work text streams only as the answer to a steered human message (#914).
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "follow-up",
				verb: "chat.send",
				params: {
					origin: { platform: "slack", kind: "channel", conversationId: "C1" },
					messageId: "C1:2.0",
					text: "found anything?",
					engagement: { mentioned: true, group: true, authorId: "U1" },
				},
			})}\n`,
		);
		await eventually(() => port.steers.length === 1, "follow-up was not steered");
		port.emitAssistant(send.sessionId, "The first finding is a timeout", "finding", send.opRef);
		await eventually(() => posts.length === 1, "first streamed part was not posted");
		port.complete(send.opRef, "The fix is ready\n[BREAK]\nThe rollout is complete");
		await eventually(
			() => updates.length === 2,
			() =>
				`terminal parts were not folded: ${JSON.stringify({ posts, updates, events: frames.filter((frame) => frame.event === "chat.message" || (frame.event === "chat.progress" && frame.payload.final)) })}`,
		);
		await eventually(
			() => frames.some((frame) => frame.event === "chat.progress" && frame.payload.final),
			"final progress missing",
		);
		const messages = frames
			.filter((frame) => frame.event === "chat.message" && frame.payload.text && !frame.payload.reaction)
			.map((frame) => frame.payload);
		expect(messages.map((message) => message.text)).toEqual([
			"The first finding is a timeout",
			"The fix is ready",
			"The rollout is complete",
		]);
		const turnId = frames.find((frame) => frame.event === "chat.progress" && frame.payload.final).payload.turnId;
		expect(messages.map((message) => message.turnId)).toEqual([turnId, turnId, turnId]);
		expect(new Set(messages.map((message) => message.deliveryId)).size).toBe(3);
		expect(messages.map((message) => message.final)).toEqual([false, false, true]);
		expect(posts).toEqual([["C1", "The first finding is a timeout", "1.0"]]);
		expect(updates).toEqual([
			["C1", "9.0", "The first finding is a timeout\n\nThe fix is ready"],
			["C1", "9.0", "The first finding is a timeout\n\nThe fix is ready\n\nThe rollout is complete"],
		]);
		await live.close(turnId);
		const requests: { verb: string; params: unknown }[] = [];
		const replayGateway = {
			async request<T = unknown>(verb: string, params?: unknown): Promise<T> {
				requests.push({ verb, params });
				return {} as T;
			},
		};
		await settleSlackDelivery(
			replayGateway,
			api,
			{ ...messages[0], duplicateWarning: true },
			console,
			undefined,
			undefined,
			live,
		);
		expect(requests).toEqual([
			{
				verb: "delivery.confirm",
				params: {
					deliveryId: messages[0].deliveryId,
					platformMessageId: "C1:9.0",
					contextText: "The first finding is a timeout\n\nThe fix is ready\n\nThe rollout is complete",
				},
			},
		]);
		expect(posts).toHaveLength(1);
		expect(updates).toHaveLength(2);
	} finally {
		socket?.end();
		adapter.stop();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("chat.progress marks bot-admitted channel policies with statusMessageAllowed=false", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-progress-status-allowed-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		channels: { "bot-room": { engagement: "open", audience: "all" } },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "turn",
				verb: "chat.send",
				params: {
					origin: { platform: "discord", kind: "channel", conversationId: "bot-room" },
					text: "hello",
					engagement: { mentioned: false, group: true, authorId: "human-1" },
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "turn was not sent");
		await eventually(
			() => frames.some((frame) => frame.event === "chat.progress" && frame.payload.statusMessageAllowed === false),
			"bot-admitted chat.progress did not carry statusMessageAllowed=false",
		);
		port.complete(port.sends[0]!.opRef, "done");
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("closed-gate allowlisted bot thread follow-ups carry statusMessageAllowed=false", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-progress-thread-status-"));
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: "T1",
		parentId: "C1",
	};
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		mentionAllowlist: ["owner-1", "sibling-bot"],
		channels: { C1: { engagement: "closed" } },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		progress: { firstAfterMs: 0, intervalMs: 5 },
		onStop: () => database.close(),
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const frames: any[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "negotiation did not complete");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "first",
				verb: "chat.send",
				params: {
					origin: threadOrigin,
					text: "first",
					engagement: { mentioned: true, group: true, authorId: "owner-1" },
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 1, "first turn was not sent");
		port.complete(port.sends[0]!.opRef, "done");
		await eventually(
			() => database.inbox.originTriggeredTurn(originKey(threadOrigin)),
			"thread trigger was not recorded",
		);
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "second",
				verb: "chat.send",
				params: {
					origin: threadOrigin,
					text: "sibling follow-up",
					engagement: { mentioned: false, group: true, authorId: "sibling-bot", authorIsBot: true },
				},
			})}\n`,
		);
		await eventually(() => port.sends.length === 2, "bot thread follow-up was not admitted as a turn");
		const secondTurnId = frames.find((frame) => frame.type === "response" && frame.id === "second")?.result?.turnId;
		await eventually(
			() =>
				frames.some(
					(frame) =>
						frame.event === "chat.progress" &&
						frame.payload.turnId === secondTurnId &&
						frame.payload.statusMessageAllowed === false,
				),
			"closed-gate thread follow-up progress did not carry statusMessageAllowed=false",
		);
		socket.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "status-live", verb: "gateway.status", params: {} })}\n`,
		);
		await eventually(
			() => frames.some((frame) => frame.type === "response" && frame.id === "status-live"),
			"live gateway.status response missing",
		);
		const liveResult = frames.find((frame) => frame.type === "response" && frame.id === "status-live")?.result;
		expect(liveResult?.activeTurns).toContainEqual({ turnId: secondTurnId, origin: threadOrigin });
		port.complete(port.sends[1]!.opRef, "done");
		let activeAfterTerminal = true;
		for (let attempt = 0; attempt < 50 && activeAfterTerminal; attempt++) {
			const id = `status-done-${attempt}`;
			socket.write(`${JSON.stringify({ v: "0.1", type: "request", id, verb: "gateway.status", params: {} })}\n`);
			await eventually(
				() => frames.some((frame) => frame.type === "response" && frame.id === id),
				"gateway.status after terminal missing",
			);
			const result = frames.find((frame) => frame.type === "response" && frame.id === id)?.result;
			activeAfterTerminal = result?.activeTurns?.some((turn: { turnId?: string }) => turn.turnId === secondTurnId);
			if (activeAfterTerminal) await Bun.sleep(10);
		}
		expect(activeAfterTerminal).toBe(false);
	} finally {
		socket?.end();
		await server.stop();
		await rm(home, { recursive: true, force: true });
	}
});
