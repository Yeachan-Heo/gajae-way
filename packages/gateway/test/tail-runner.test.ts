import { expect, test } from "bun:test";
import {
	decodeStreamFrame,
	isUnwrittenRelayRequest,
	MAX_RELAY_REQUEST_FRAME_BYTES,
	RelayClosedError,
	RelayPayloadTooLargeError,
	TailCapacityError,
	TailRunner,
} from "../src/orchestrator/tail-runner";
import { scriptedRelay } from "./session-port.fake";

test("oversized prompts omit only rebuilt context before the write fence", async () => {
	const relay = scriptedRelay(async () => ({ ok: true }));
	const runner = new TailRunner({ stream: relay.spawn, repo: "/tmp" });
	const handle = await runner.attach({ sessionId: "sdk-rebuild-limit", brokerGeneration: 0, repo: "/tmp" });
	const events: string[] = [];
	const images = [{ data: "aW1hZ2U=", mimeType: "image/jpeg" }];
	const textWithoutRebuild = "trusted bootstrap\n\noriginal user text";
	// JSON escaping, not raw text length, pushes this prompt over the wire limit.
	const text = `${'"'.repeat(MAX_RELAY_REQUEST_FRAME_BYTES / 2)}\n\n${textWithoutRebuild}`;
	expect(Buffer.byteLength(text, "utf8")).toBeLessThan(MAX_RELAY_REQUEST_FRAME_BYTES);
	const options = {
		promptTextWithoutRebuild: textWithoutRebuild,
		onRebuildOmitted: () => {
			expect(relay.requests).toHaveLength(0);
			events.push("omitted");
		},
		beforeWrite: () => events.push("write"),
		onPayloadTooLarge: () => events.push("rejected"),
	};
	await handle.control("turn.prompt", { text, clientRef: "original-ref", images }, options);
	expect(events).toEqual(["omitted", "write"]);
	expect(relay.requests[0]!.input).toEqual({ text: textWithoutRebuild, clientRef: "original-ref", images });

	events.length = 0;
	await handle.control("turn.prompt", { text: "small", clientRef: "small-ref" }, options);
	expect(events).toEqual(["write"]);
	expect(relay.requests[1]!.input).toEqual({ text: "small", clientRef: "small-ref" });

	events.length = 0;
	await expect(
		handle.control(
			"turn.prompt",
			{ text, clientRef: "still-large", images },
			{
				...options,
				promptTextWithoutRebuild: "x".repeat(MAX_RELAY_REQUEST_FRAME_BYTES),
			},
		),
	).rejects.toBeInstanceOf(RelayPayloadTooLargeError);
	expect(events).toEqual(["rejected"]);
	expect(relay.requests).toHaveLength(2);
	await handle.close();
});

test("request frames enforce the UTF-8 byte limit before writing and keep the relay usable", async () => {
	expect(MAX_RELAY_REQUEST_FRAME_BYTES).toBe(262_144);
	const relay = scriptedRelay(async (request) => ({ ok: true, result: { operation: request.operation } }));
	const runner = new TailRunner({ stream: relay.spawn, repo: "/tmp" });
	const handle = await runner.attach({ sessionId: "sdk-frame-limit", brokerGeneration: 0, repo: "/tmp" });
	const connectionId = relay.streams[0]!.connectionId;
	const images = [{ data: "aW1hZ2U=", mimeType: "image/jpeg" }];
	const emptyTextFrame = {
		type: "control_request",
		id: "gw-0-1",
		connectionId,
		operation: "boundary",
		input: { text: "", images },
		confirm: false,
	};
	const exactTextBytes = 262_144 - Buffer.byteLength(JSON.stringify(emptyTextFrame), "utf8");
	const exactText = "a".repeat(exactTextBytes);
	const exactFrame = { ...emptyTextFrame, input: { text: exactText, images } };
	expect(Buffer.byteLength(JSON.stringify(exactFrame), "utf8")).toBe(262_144);
	await expect(handle.control("boundary", { text: exactText, images })).resolves.toEqual({
		ok: true,
		result: { operation: "boundary" },
	});

	const overflowText = `${"a".repeat(exactTextBytes)}漢`;
	const overflow = await handle.control("boundary", { text: overflowText, images }).catch((error: unknown) => error);
	expect(overflow).toBeInstanceOf(RelayPayloadTooLargeError);
	expect(overflow).not.toBeInstanceOf(RelayClosedError);
	expect(isUnwrittenRelayRequest(overflow)).toBe(true);
	expect((overflow as Error).message).not.toContain(overflowText);
	expect(relay.streams[0]!.written.filter((frame) => frame.type === "control_request")).toHaveLength(1);

	await expect(handle.control("small", { text: "still usable" })).resolves.toEqual({
		ok: true,
		result: { operation: "small" },
	});
	expect(relay.requests.map((request) => request.operation)).toEqual(["boundary", "small"]);
	expect(
		relay.streams[0]!.written.filter((frame) => frame.type === "control_request").map((frame) => frame.id),
	).toEqual(["gw-0-1", "gw-0-2"]);
	await handle.close();
});

test("decodes real gjc awaited-jobs notice frames from the relay stream", () => {
	for (const source of ["awaited-jobs-wait", "awaited-jobs-resume"] as const) {
		const frame = {
			type: "event",
			kind: "notice",
			commandId: "cmd-1",
			turnId: "turn-1",
			payload: {
				event_type: "notice",
				event: {
					type: "notice",
					level: "info",
					message: source === "awaited-jobs-wait" ? "Waiting for awaited jobs." : "Awaited job wait released.",
					source,
				},
			},
		};
		expect(decodeStreamFrame(frame)).toEqual([
			{
				kind: "notice",
				rawKind: "notice",
				commandId: "cmd-1",
				turnId: "turn-1",
				payload: { source },
				steerEcho: false,
				idle: false,
			},
		]);
	}
});

test("passive observer attach uses only free capacity and never evicts an existing handle", async () => {
	const relay = scriptedRelay(async () => ({ ok: true }));
	const runner = new TailRunner({ stream: relay.spawn, repo: "/tmp", maxTailProcesses: 1 });
	const existing = await runner.attach({ sessionId: "existing", brokerGeneration: 0, repo: "/tmp" });
	existing.setObserving(true);
	expect(runner.availableSlots).toBe(0);
	await expect(
		runner.attach({ sessionId: "passive", brokerGeneration: 0, repo: "/tmp", priority: "passive" }),
	).rejects.toBeInstanceOf(TailCapacityError);
	expect(runner.activeCount).toBe(1);
	expect(existing.connectionEpoch).toBeDefined();
	// Current work can still capacity-evict the observer, preserving the old bound.
	const current = await runner.attach({ sessionId: "current", brokerGeneration: 0, repo: "/tmp" });
	expect(runner.activeCount).toBe(1);
	await current.close();
});
