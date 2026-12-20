import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

test("an unparseable authoring response after the event file committed settles terminally without replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-committed-response-"));
	const repo = join(directory, "workspace");
	const eventDir = join(repo, "memory", "events", "2026", "12");
	await mkdir(eventDir, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "sns-research",
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	let responds = 0;
	let sideEffectWrites = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_sessionId, text) => {
			responds++;
			const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
			for (const { eventId } of events) {
				sideEffectWrites++;
				await writeFile(
					join(eventDir, `sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`),
					JSON.stringify({ eventId, outcome: "stale_already_covered_noop" }),
				);
			}
			return "I wrote and committed the event file, but this final envelope is not parseable JSON";
		},
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		repo,
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	let eventId: string | undefined;
	try {
		eventId = await pipeline.submitAwaitable(monitor.monitorId, "sns.research", {});
		const event = database.monitors.eventGet(eventId);
		expect(event?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "committed_envelope_unreadable",
			committed: true,
			idempotencyKey: `monitor-event:${eventId}`,
			eventFile: `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("authoring_response_invalid_committed");
		expect(failure?.detail).toContain(`monitor-event:${eventId}`);
		expect(failure?.protocol_reason).toBe("protocol_unparseable_json");

		expect(pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "side_effects_committed",
		});
		await pipeline.reconcile();
		expect(responds).toBe(1);
		expect(sideEffectWrites).toBe(1);
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
