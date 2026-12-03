import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { type TailAttachInput, type TailFrame, TailRunner } from "../src/orchestrator/tail-runner";
import { InterimSpeechGate } from "../src/server/interim-speech";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort, scriptedRelay } from "./session-port.fake";

async function eventually(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 200; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

type WireFrame = {
	type: string;
	event?: string;
	payload?: { text?: string; final?: boolean };
};

async function withRunningTurn(run: (harness: {
	message(role: string, id: string, text: string): Promise<TailFrame>;
	tool(): Promise<TailFrame>;
	steer(): Promise<void>;
	finish(text: string): Promise<void>;
	messages(): string[];
	notifications(): number;
	decisions(): unknown[];
}) => Promise<void>): Promise<void> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-mid-work-steer-"));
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
	const relay = scriptedRelay(async () => ({ ok: true, result: {} }));
	const runner = new TailRunner({ stream: relay.spawn, repo: home });
	const processed: TailFrame[] = [];
	class WireTailPort extends ScriptedSessionPort {
		override async attachTail(input: TailAttachInput) {
			return runner.attach({
				...input,
				onFrame: async (frame) => {
					await input.onFrame?.(frame);
					processed.push(frame);
				},
			});
		}
	}
	const port = attachTestBrokerOwnership(database, new WireTailPort(), join(home, "agent"));
	// Call-through spies observe the actual server lifecycle gate, not a test reimplementation.
	const notify = spyOn(InterimSpeechGate.prototype, "notifySteered");
	const admit = spyOn(InterimSpeechGate.prototype, "admit");
	const server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const received: WireFrame[] = [];
	try {
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) received.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => received.length > 0, "gateway handshake did not complete");
		const sendChat = (messageId: string, text: string) => socket?.write(`${JSON.stringify({
			v: "0.1", type: "request", id: messageId, verb: "chat.send",
			params: {
				origin: { platform: "loopback", kind: "loopback", conversationId: "mid-work" },
				messageId, text,
			},
		})}\n`);
		sendChat("initial-prompt", "Please fix the issue.");
		await eventually(() => port.sends.length === 1, "initial turn was not accepted");
		const send = port.sends[0]!;
		const stream = relay.streams.find((candidate) => candidate.sessionId === send.sessionId)!;
		expect(stream).toBeDefined();
		const correlation = { commandId: `command-${send.opRef}`, turnId: `turn-${send.opRef}` };
		const emit = async (kind: string, event: Record<string, unknown>): Promise<TailFrame> => {
			const count = processed.length;
			stream.host({ type: "event", kind, payload: { event_type: kind, event }, ...correlation });
			await eventually(() => processed.length > count, `tail did not process ${kind}`);
			return processed[count]!;
		};
		const messages = () => received.filter((frame) => frame.event === "chat.message").map((frame) => frame.payload?.text ?? "");
		await run({
			message: (role, id, text) => emit("message_end", { message: { role, id, content: [{ type: "text", text }] } }),
			tool: () => emit("tool_execution_start", { toolName: "read", toolCallId: "read-write-ts", args: { path: "write.ts" } }),
			steer: async () => {
				sendChat("human-steer", "Explain the fix before continuing.");
				await eventually(() => port.steers.length === 1, "mid-turn message was not injected as a steer");
				await eventually(() => database.inbox.turnRows(send.opRef).some((row) => row.message_id === "human-steer" && row.turn_state === "done"), "steer acceptance was not persisted");
				expect(port.sends).toHaveLength(1);
			},
			finish: async (text) => {
				// Fake only the broker status/body; terminal bytes still traverse the real TailRunner.
				port.complete(send.opRef, text);
				stream.host({ type: "agent_end", ...correlation, outcome: { reason: "end_turn" } });
				await eventually(() => messages().includes(text), "terminal answer was not delivered");
			},
			messages,
			notifications: () => notify.mock.calls.length,
			decisions: () => admit.mock.results.map((result) => result.value),
		});
	} finally {
		socket?.end();
		await server.stop();
		notify.mockRestore();
		admit.mockRestore();
		await rm(home, { recursive: true, force: true });
	}
}

test.skip("real tail: tool call and toolResult do not unlock mid-work narration", async () => {
	await withRunningTurn(async (h) => {
		expect((await h.tool()).steerEcho).toBe(false);
		expect((await h.message("toolResult", "tool-result", "contents of write.ts")).steerEcho).toBe(false);
		expect((await h.message("assistant", "narration", "Now edit write.ts.")).steerEcho).toBe(false);
		expect(h.notifications()).toBe(0);
		expect(h.decisions()).toContainEqual({ deliver: false, reason: "narration" });
		await h.finish("The fix is complete.");
		expect(h.messages()).toEqual(["The fix is complete."]);
	});
});

test.skip("real tail: an injected human steer unlocks its assistant answer", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		// Even a matching ID cannot turn a tool result into a human steer.
		expect((await h.message("toolResult", "human-steer", "tool output")).steerEcho).toBe(false);
		await h.message("user", "unrelated-user", "A user row that was not injected.");
		expect(h.notifications()).toBe(0);
		// The contract requires the host's message.id to identify the injected inbound row.
		const echo = await h.message("user", "human-steer", "Explain the fix before continuing.");
		expect(echo.eventId).toBe("human-steer");
		expect(echo.steerEcho).toBe(true);
		expect(h.notifications()).toBe(1);
		expect((await h.message("assistant", "steer-answer", "The fix preserves the write order.")).steerEcho).toBe(false);
		expect(h.decisions()).toContainEqual({ deliver: true });
		await eventually(() => h.messages().includes("The fix preserves the write order."), "steer answer was not delivered before turn end");
		await h.finish("Done.");
		expect(h.messages()).toEqual(["The fix preserves the write order.", "Done."]);
	});
});

test.skip("real tail: one steer delivers only one answer, not subsequent narration", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.message("user", "human-steer", "Explain the fix before continuing.");
		await h.message("assistant", "answer", "The fix preserves ordering.");
		await eventually(() => h.messages().includes("The fix preserves ordering."), "steer answer was not delivered");
		await h.message("assistant", "after-answer", "Now edit write.ts.");
		expect(h.notifications()).toBe(1);
		expect(h.decisions()).toEqual([{ deliver: true }, { deliver: false, reason: "narration" }]);
		await h.finish("Finished.");
		expect(h.messages()).toEqual(["The fix preserves ordering.", "Finished."]);
	});
});

test.skip("real tail: initial prompt does not arm a steer or suppress its terminal answer", async () => {
	await withRunningTurn(async (h) => {
		await h.message("user", "initial-prompt", "Please fix the issue.");
		expect(h.notifications()).toBe(0);
		await h.message("assistant", "initial-answer", "Here is the answer.");
		expect(h.decisions()).toEqual([{ deliver: false, reason: "narration" }]);
		await h.finish("Here is the answer.");
		expect(h.messages()).toEqual(["Here is the answer."]);
	});
});

test.skip("real tail: final answer is unconditional even when no steer unlocked interim delivery", async () => {
	await withRunningTurn(async (h) => {
		await h.message("user", "unrelated-user", "Not an injected steer.");
		await h.message("custom", "custom-row", "Not a human steer either.");
		await h.message("assistant", "working", "I am still working.");
		expect(h.notifications()).toBe(0);
		expect(h.decisions()).toEqual([{ deliver: false, reason: "narration" }]);
		await h.finish("Final answer without a steer.");
		expect(h.messages()).toEqual(["Final answer without a steer."]);
	});
});
