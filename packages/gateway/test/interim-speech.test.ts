import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { InterimSpeechGate } from "../src/server/interim-speech";
import type { GatewayServer } from "../src/server/server";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

let directory = "";
let server: GatewayServer | undefined;
afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

// ---------------------------------------------------------------------------
// Steer-driven gate: basic behavior
// ---------------------------------------------------------------------------

test("empty text is never delivered", () => {
	const gate = new InterimSpeechGate();
	expect(gate.admit("", 0)).toEqual({ deliver: false, reason: "empty" });
	expect(gate.admit("   ", 0)).toEqual({ deliver: false, reason: "empty" });
});

test("without a steer, mid-work assistant text is suppressed as narration", () => {
	const gate = new InterimSpeechGate();
	expect(gate.admit("Now edit write.ts.", 0)).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("I found the issue in auth.ts", 0)).toEqual({ deliver: false, reason: "narration" });
});

test("after notifySteered, the next mid-work assistant text IS delivered", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("I found the issue in auth.ts", 0)).toEqual({ deliver: true });
});

test("the first text after a steer is delivered, subsequent text without a new steer is suppressed", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("response to steer", 0)).toEqual({ deliver: true });
	// No new steer, so this is suppressed
	expect(gate.admit("more work narration", 0)).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("even more work", 0)).toEqual({ deliver: false, reason: "narration" });
});

test("multiple steers reset the state: each steer unlocks one delivery", () => {
	const gate = new InterimSpeechGate();
	// First steer
	gate.notifySteered();
	expect(gate.admit("first response", 0)).toEqual({ deliver: true });
	expect(gate.admit("not delivered", 0)).toEqual({ deliver: false, reason: "narration" });
	// Second steer
	gate.notifySteered();
	expect(gate.admit("second response", 0)).toEqual({ deliver: true });
	expect(gate.admit("not delivered again", 0)).toEqual({ deliver: false, reason: "narration" });
});

// ---------------------------------------------------------------------------
// Integration tests using ScriptedSessionPort/test-broker seam
// ---------------------------------------------------------------------------

test("steer-driven delivery: mid-work without steer suppressed, with steer delivered", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-steer-driven-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-test": { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
	});

	// Connect client to the gateway's Unix socket
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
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

	// Send hello
	socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}
`);
	await Bun.sleep(100);

	// Send a channel message to trigger a turn
	const requestId = "req-steer";
	socket.write(
		`${JSON.stringify({
			v: "0.1",
			type: "request",
			id: requestId,
			verb: "chat.send",
			params: {
				origin: { platform: "discord", kind: "channel", conversationId: "chan-test" },
				text: "trigger turn",
				messageId: "m-1",
				engagement: { mentioned: true, group: true, authorId: "user-1" },
			},
		})}
`,
	);

	// Wait for the turn to be sent to the session port
	for (let attempt = 0; attempt < 100 && sessionPort.sends.length < 1; attempt++) {
		await Bun.sleep(10);
	}
	expect(sessionPort.sends).toHaveLength(1);

	const send = sessionPort.sends[0]!;

	// Emit first mid-work text WITHOUT a steer: should be suppressed
	sessionPort.emitAssistant(send.sessionId, "Now edit write.ts.", "event-1", send.opRef);
	await Bun.sleep(5);

	// Emit steer: simulated as a message_end frame with steerEcho
	sessionPort.emitSteerEcho(send.sessionId, "user steer", "steer-1");
	await Bun.sleep(5);

	// Emit second mid-work text AFTER the steer: should be delivered
	sessionPort.emitAssistant(send.sessionId, "I will now respond to your steer.", "event-2", send.opRef);
	await Bun.sleep(5);

	// Emit third mid-work text without a new steer: should be suppressed
	sessionPort.emitAssistant(send.sessionId, "Continuing work...", "event-3", send.opRef);
	await Bun.sleep(5);

	// Emit the final answer
	sessionPort.complete(send.opRef, "final-answer-steer");

	// Wait for messages to reach the client
	for (let attempt = 0; attempt < 200; attempt++) {
		const messages = frames.filter((f: any) => f.type === "event" && f.event === "chat.message");
		if (messages.length >= 2) break; // Should have 1 interim (after steer) + 1 terminal
		await Bun.sleep(10);
	}

	socket.end();

	const messages = frames.filter((f: any) => f.type === "event" && f.event === "chat.message");

	// Should have exactly 2 messages: 1 interim (steer response) + 1 terminal (final answer)
	expect(messages.length).toBe(2);
	expect(messages[0]!.payload.text).toBe("I will now respond to your steer.");
	expect(messages[1]!.payload.text).toBe("final-answer-steer");
});
