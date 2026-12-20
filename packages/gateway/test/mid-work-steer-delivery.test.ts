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
	payload?: { text?: string; final?: boolean; reaction?: unknown; origin?: { conversationId?: string } };
};

async function withRunningTurn(
	run: (harness: {
		message(role: string, id: string, text: string): Promise<TailFrame>;
		tool(): Promise<TailFrame>;
		steer(withRelays?: boolean): Promise<void>;
		/** The host's user-row echo of the steer exactly as the gateway injected it. */
		echoSteer(id?: string, index?: number): Promise<TailFrame>;
		finish(text: string): Promise<void>;
		messages(conversationId?: string): string[];
		recall(): string[];
		dailyCaptures(): string[];
		notifications(): number;
		decisions(): unknown[];
	}) => Promise<void>,
): Promise<void> {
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
		channels: { "mid-work": { engagement: "open" }, "report-room": { engagement: "open" } },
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
		const sendChat = (messageId: string, text: string) =>
			socket?.write(
				`${JSON.stringify({
					v: "0.1",
					type: "request",
					id: messageId,
					verb: "chat.send",
					params: {
						// Loopback writes only the terminal reply to the requester; chat platforms broadcast mid-work parts.
						origin: { platform: "discord", kind: "channel", conversationId: "mid-work" },
						messageId,
						text,
						engagement: { mentioned: true, group: true, authorId: "human-1" },
					},
				})}\n`,
			);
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
		const messages = (conversationId = "mid-work") =>
			received
				.filter(
					(frame) =>
						frame.event === "chat.message" &&
						!frame.payload?.reaction &&
						frame.payload?.origin?.conversationId === conversationId,
				)
				.map((frame) => frame.payload?.text ?? "");
		await run({
			message: (role, id, text) => emit("message_end", { message: { role, id, content: [{ type: "text", text }] } }),
			tool: () =>
				emit("tool_execution_start", { toolName: "read", toolCallId: "read-write-ts", args: { path: "write.ts" } }),
			steer: async (withRelays) => {
				const count = port.steers.length;
				if (withRelays) {
					const originKey = "discord/channel/mid-work";
					const handoff = {
						chain: ["discord/channel/source", originKey],
						sourceOriginKey: "discord/channel/source",
						sourceMessageId: "source",
						at: new Date().toISOString(),
					};
					database.transaction((tx) => {
						for (const kind of ["handoff", "wake"]) {
							database.inbox.enqueue(tx, {
								messageId: `${kind}:relay`,
								originKey,
								originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "mid-work" }),
								body: `Internal ${kind}`,
								engagementJson: JSON.stringify({ mentioned: false, group: true, handoff }),
							});
						}
					});
				}
				const messageId = `human-steer-${count}`;
				sendChat(messageId, `Explain the fix before continuing (${count}).`);
				await eventually(
					() => port.steers.length === count + (withRelays ? 3 : 1),
					"mid-turn message was not injected as a steer",
				);
				await eventually(
					() =>
						database.inbox
							.turnRows(send.opRef)
							.some((row) => row.message_id === messageId && row.turn_state === "done"),
					"steer acceptance was not persisted",
				);
				expect(port.sends).toHaveLength(1);
			},
			echoSteer: (id = "steer-echo", index = 0) =>
				emit("message_end", {
					message: { role: "user", id, content: [{ type: "text", text: port.steers[index]!.text }] },
				}),
			finish: async (text) => {
				// The terminal answer is the turn's last assistant message on the real tail.
				await emit("message_end", {
					message: { role: "assistant", id: "final-answer", content: [{ type: "text", text }] },
				});
				port.complete(send.opRef, text);
				stream.host({ type: "agent_end", ...correlation, outcome: { reason: "end_turn" } });
				await eventually(
					() => messages().some((message) => message === text || message.startsWith(`${text}\n`)),
					"terminal answer was not delivered",
				);
			},
			messages,
			recall: () => database.inbox.recallRows().map((row) => row.text),
			dailyCaptures: () =>
				database.memory
					.rows()
					.filter((row) => row.kind === "daily_capture")
					.map((row) => (JSON.parse(row.payload_json) as { replyText?: string }).replyText ?? ""),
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

test("real tail: tool call and toolResult do not unlock mid-work narration", async () => {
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

test("real tail: an injected human steer unlocks its assistant answer", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		// A tool result, or a user row the gateway did not inject, is not the steer.
		expect((await h.message("toolResult", "tool-result", "tool output")).steerEcho).toBe(false);
		await h.message("user", "unrelated-user", "A user row that was not injected.");
		expect(h.notifications()).toBe(0);
		await h.echoSteer();
		expect(h.notifications()).toBe(1);
		expect((await h.message("assistant", "steer-answer", "The fix preserves the write order.")).steerEcho).toBe(false);
		expect(h.decisions()).toContainEqual({ deliver: true });
		await eventually(
			() => h.messages().includes("The fix preserves the write order."),
			"steer answer was not delivered before turn end",
		);
		await h.finish("Done.");
		expect(h.messages()).toEqual(["The fix preserves the write order.", "Done."]);
	});
});

test("real tail: terminal recall and daily memory include the final answer after a steer reply", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.message("assistant", "steer-answer", "The fix preserves the write order.");
		await eventually(
			() => h.messages().includes("The fix preserves the write order."),
			"steer answer was not delivered before turn end",
		);
		await h.finish("Done.");
		await eventually(() => h.recall().some((entry) => entry.includes("Done.")), "recall omitted the terminal answer");
		await eventually(
			() => h.dailyCaptures().some((entry) => entry.includes("Done.")),
			"daily memory omitted the terminal answer",
		);
		expect(h.recall().at(0)).toContain("The fix preserves the write order.");
		expect(h.recall().at(0)).toContain("Done.");
		expect(h.dailyCaptures().at(0)).toContain("The fix preserves the write order.");
		expect(h.dailyCaptures().at(0)).toContain("Done.");
	});
});

test("real tail: handoff and wake echoes cannot unlock speech; work steps preserve the human reply", async () => {
	await withRunningTurn(async (h) => {
		await h.steer(true);
		await h.echoSteer("handoff", 0);
		await h.message("assistant", "handoff-response", "Internal relay response.");
		await h.echoSteer("wake", 1);
		await h.message("assistant", "wake-response", "Internal wake response.");
		expect(h.notifications()).toBe(0);
		await h.echoSteer("human", 2);
		expect(h.notifications()).toBe(1);
		await h.message("assistant", "narration", "Now edit write.ts.");
		await h.message("assistant", "inspection", "I'll check the logs.\nMEDIA: /tmp/private.txt");
		await h.message("assistant", "answer", "The fix preserves ordering.");
		await eventually(() => h.messages().includes("The fix preserves ordering."), "steer reply was lost");
		await h.finish("Finished.");
		// Held Discord MEDIA rides native terminal text; the adapter validates it there.
		expect(h.messages()).toEqual(["The fix preserves ordering.", "Finished.\nMEDIA:/tmp/private.txt"]);
	});
});

test("real tail: reaction-only speech leaves the steer reply available", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.message("assistant", "reaction", "[REACT:eyes]");
		await h.message("assistant", "answer", "The fix preserves ordering.");
		await eventually(() => h.messages().includes("The fix preserves ordering."), "steer answer was not delivered");
		await h.finish("Finished.");
		expect(h.messages()).toEqual(["The fix preserves ordering.", "Finished."]);
	});
});

test("real tail: multiple steers retain replies across directive-only and reaction-only output", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.steer();
		await h.echoSteer("second-steer-echo", 1);
		expect(h.notifications()).toBe(2);
		await h.message("assistant", "directive", "[HANDOFF:missing-target]\nInternal routing note.");
		await h.message("assistant", "reaction", "[REACT:eyes]");
		await h.message("assistant", "first-answer", "The first fix preserves ordering.");
		await h.message("assistant", "second-answer", "The second fix preserves retries.");
		await h.message("assistant", "narration", "Now edit write.ts.");
		expect(h.decisions()).toEqual([
			{ deliver: false, reason: "empty" },
			{ deliver: true },
			{ deliver: true },
			{ deliver: true },
			{ deliver: false, reason: "narration" },
		]);
		await h.finish("Finished.");
		expect(h.messages()).toEqual([
			"The first fix preserves ordering.",
			"The second fix preserves retries.",
			"Finished.",
		]);
	});
});

test("real tail: explicit SILENT consumes one steer reply rather than unlocking narration", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.steer();
		await h.echoSteer("second-steer-echo", 1);
		await h.message("assistant", "silent-answer", "[SILENT]");
		await h.message("assistant", "second-answer", "The second fix preserves retries.");
		await h.message("assistant", "narration", "Now edit write.ts.");
		expect(h.decisions()).toEqual([
			{ deliver: false, reason: "silent" },
			{ deliver: true },
			{ deliver: false, reason: "narration" },
		]);
		await h.finish("Finished.");
		expect(h.messages()).toEqual(["The second fix preserves retries.", "Finished."]);
	});
});

test("real tail: a closing silence marker after prose declines the steer", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.message("assistant", "decline", "Nothing to add.\n\n[SILENT]");
		await h.message("assistant", "narration", "Now edit write.ts.");
		await h.finish("Finished.");
		expect(h.messages()).toEqual(["Finished."]);
	});
});

test("real tail: one steer delivers only one answer, not subsequent narration", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		// The same echo replayed cannot arm a second answer.
		await h.echoSteer("steer-echo-replay");
		expect(h.notifications()).toBe(1);
		await h.message("assistant", "answer", "The fix preserves ordering.");
		await eventually(() => h.messages().includes("The fix preserves ordering."), "steer answer was not delivered");
		await h.message("assistant", "after-answer", "Now edit write.ts.");
		expect(h.notifications()).toBe(1);
		expect(h.decisions()).toEqual([{ deliver: true }, { deliver: false, reason: "narration" }]);
		await h.finish("Finished.");
		expect(h.messages()).toEqual(["The fix preserves ordering.", "Finished."]);
	});
});

test("real tail: initial prompt does not arm a steer or suppress its terminal answer", async () => {
	await withRunningTurn(async (h) => {
		await h.message("user", "initial-prompt", "Please fix the issue.");
		expect(h.notifications()).toBe(0);
		await h.message("assistant", "initial-answer", "Here is the answer.");
		expect(h.decisions()).toEqual([{ deliver: false, reason: "narration" }]);
		await h.finish("Here is the answer.");
		expect(h.messages()).toEqual(["Here is the answer."]);
	});
});

test("real tail: final answer is unconditional even when no steer unlocked interim delivery", async () => {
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

test("real tail: work narration with a POST does not consume the pending steer reply", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.message("assistant", "mixed-post", "Now edit write.ts. [POST:report-room] Status update.");
		expect(h.messages("mid-work")).toEqual([]);
		expect(h.messages("report-room")).toEqual([]);
		await h.message("assistant", "steer-reply", "The fix preserves ordering.");
		await eventually(
			() => h.messages("mid-work").includes("The fix preserves ordering."),
			"steer reply was consumed by work narration with a POST",
		);
		await h.finish("Finished.");
		expect(h.messages("mid-work")).toEqual(["The fix preserves ordering.", "Finished."]);
		await eventually(
			() => h.messages("report-room").includes("Status update."),
			"held POST was not delivered at turn end",
		);
		expect(h.messages("report-room")).toEqual(["Status update."]);
	});
});

test("real tail: colon-linked result after a work-intent prefix is delivered as the steer answer", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		const answer = "I'll test the event: the actor drops it because the event ID was replayed.";
		await h.message("assistant", "colon-result", answer);
		await eventually(() => h.messages().includes(answer), "colon-linked result was not delivered");
		await h.finish("Done.");
		expect(h.messages()).toEqual([answer, "Done."]);
	});
});

test("real tail: trace narration leaves the pending steer credit for the answer before a different terminal", async () => {
	await withRunningTurn(async (h) => {
		await h.steer();
		await h.echoSteer();
		await h.message("assistant", "trace-narration", "I'll trace the call chain now.");
		expect(h.messages()).toEqual([]);
		const answer = "The duplicate is dropped at the actor.";
		await h.message("assistant", "trace-answer", answer);
		await eventually(() => h.messages().includes(answer), "trace narration consumed the steer credit");
		await h.finish("Done.");
		expect(h.messages()).toEqual([answer, "Done."]);
	});
});
