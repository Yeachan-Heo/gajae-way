import { expect, spyOn, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, originKey } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { isAuthoredEchoSuspected } from "../src/monitors/compaction";
import {
	buildMonitorAuthoringPrompt,
	MONITOR_AUTHORING_HEADER,
	MONITOR_AUTHORING_REPORT_RULE,
	MonitorPropagator,
} from "../src/monitors/propagate";
import { MONITOR_INSTRUCTION_MAX_LENGTH, MonitorRegistry } from "../src/monitors/registry";
import { EN_CATALOG, KO_CATALOG } from "../src/server/localization";
import { startStdioServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";

import { ScriptedSessionPort, sessionPortFromScript } from "./session-port.fake";

const RUNTIME_FEEDBACK_INSTRUCTION =
	"Review the last 24 hours of runtime operation. Report actual friction, failures and latency with public-safe evidence only. Check existing issues before proposing a new one.";
const RUNTIME_FEEDBACK_EVENT_TYPE = "gajaeway.runtime-feedback.daily";

const CONTRACT_ONLY_DAILY_NOTES = [
	{
		date: "2026-10-12",
		note: `What the run should do: ${RUNTIME_FEEDBACK_INSTRUCTION} This review was scheduled for 2026-10-12T11:00Z.`,
	},
	{
		date: "2026-10-13",
		note: "The daily runtime-feedback review was scheduled for 2026-10-13T11:00Z to review the last 24 hours of runtime operation and report actual friction, failures and latency with public-safe evidence. It describes the event only and does not confirm the review ran or what it found. Check existing issues before proposing a new one.",
	},
	{
		date: "2026-10-14",
		note: "The daily runtime feedback review was scheduled for 2026-10-14T11:00Z to look back over the last 24 hours, describe operational friction, failures and delays, and check existing issues before proposing a new one. This note only describes the event and does not confirm that the review ran or what it found.",
	},
	{
		date: "2026-10-15",
		note: "Today's target is a retrospective of runtime activity for the previous 24 hours: identify friction, failures, and latency, then consider existing issues before raising another. The event was scheduled at 2026-10-15T11:00Z; this only describes the target and does not confirm work.",
	},
	{
		date: "2026-10-16",
		note: "A daily review was due at 2026-10-16T11:00Z to examine recent runtime operations, capture problems and slowdowns, and consider current issues before proposing a new issue. This note describes the assignment only; it does not confirm that anything ran or what was found.",
	},
	{
		date: "2026-10-17",
		note: "The scheduled review at 2026-10-17T11:00Z covers the last 24 hours of runtime operation: report actual friction, failures and latency using public-safe evidence; check existing issues before proposing a new one. This note only describes the task; it does not confirm that review ran or what it found.",
	},
	{
		date: "2026-10-18",
		note: "The daily runtime feedback review was scheduled for 2026-10-18T11:00Z to inspect the last 24 hours of operation, report friction, failures and latency with public-safe evidence, and check existing issues before suggesting another. This note only describes the event. It does not confirm that the review ran or say what it found.",
	},
] as const;

function runtimeFeedbackEventContext(date: string) {
	return {
		eventType: RUNTIME_FEEDBACK_EVENT_TYPE,
		eventId: "4afac2c1-bf4b-44e8-9db4-58c453764a8b",
		payload: { at: `${date}T11:00:00.000Z` },
		firedAt: `${date}T11:00:00.000Z`,
	};
}

type TestSocketFrame = {
	readonly type?: string;
	readonly id?: string;
	readonly event?: string;
	readonly payload?: Record<string, unknown>;
	readonly result?: { readonly requeued?: readonly string[] };
	readonly error?: { readonly code?: string; readonly message?: string };
};

async function connectSocket(socketPath: string) {
	const frames: TestSocketFrame[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line) as TestSocketFrame);
			},
		},
	});
	return {
		socket,
		frames,
		send(value: unknown): void {
			socket.write(`${JSON.stringify(value)}\n`);
		},
	};
}

async function waitForCondition(check: () => boolean, attempts = 600): Promise<void> {
	for (let attempt = 0; attempt < attempts && !check(); attempt++) await Bun.sleep(5);
	expect(check()).toBe(true);
}

/** Real registry + generic SessionPort harness honoring the JSON authoring contract. */
async function harness(directory: string) {
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const prompts: string[] = [];
	const sessionPort = new ScriptedSessionPort({
		onSend: (input, scripted) => {
			prompts.push(input.text);
			scripted.complete(
				input.opRef,
				JSON.stringify(
					(JSON.parse(input.text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>).map(({ eventId }) => ({
						eventId,
						note: "recorded",
					})),
				),
			);
		},
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	return { database, registry, pipeline, prompts };
}

test("the authoring prompt orders execution before the report, with literal wording (#369)", () => {
	const events = [{ eventId: "e-1", eventType: "deploy.blocked", payload: { release: "r-1" } }];
	const prompt = buildMonitorAuthoringPrompt({ guidance: "Pull the deploy queue.", events });
	const lines = prompt.split("\n");
	// Literal phrases, not the exported constants: the wording is the fix.
	expect(lines[0]).toContain("Do the work");
	expect(lines[0]).toContain("using your tools, before you reply");
	expect(lines[1]).toBe("Task: Pull the deploy queue.");
	expect(lines[2]).toContain("Report only after the work is done");
	expect(lines[2]).toContain("restates the task instead of reporting results is rejected");
	expect(lines[3]).toBe(
		`Respond ONLY with a JSON array containing exactly one {"eventId","note"} entry per event: ${JSON.stringify(events)}`,
	);
	expect(lines).toHaveLength(4);
	expect(prompt).not.toContain("Author monitor events");
});

test("monitor authoring prompt carries the report conversation language", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-language-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "ko-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
		const monitor = registry.add({
			name: "ko-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
		});
		const prompts: string[] = [];
		const sessionPort = new ScriptedSessionPort({
			onSend: (input, scripted) => {
				prompts.push(input.text);
				const events = JSON.parse(input.text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
				scripted.complete(input.opRef, JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "보고 완료" }))));
			},
		});
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		pipeline.submit(monitor.monitorId, "deploy.blocked", {});
		await Bun.sleep(250);
		expect(prompts).toHaveLength(1);
		expect(prompts[0]).toContain("Conversation language: Korean (ko)");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor authoring prompt follows the publication audience language over a differently pinned reportTo", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-publication-language-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const reportRoom = { platform: "discord", kind: "channel", conversationId: "en-report-room" } as const;
		const publicationRoom = { platform: "discord", kind: "channel", conversationId: "ko-publication-room" } as const;
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(reportRoom),
				originRefJson: JSON.stringify(reportRoom),
				body: "Please report the result here in English.",
			});
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(publicationRoom),
				originRefJson: JSON.stringify(publicationRoom),
				body: "한국어로 결과를 보고해 주세요.",
			});
		});
		const monitor = registry.add({
			name: "publication-language-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: reportRoom,
			publication: { kind: "target", target: { origin: publicationRoom } },
		});
		const prompts: string[] = [];
		const sessionPort = new ScriptedSessionPort({
			onSend: (input, scripted) => {
				prompts.push(input.text);
				const match = input.text.match(/\[.*\]$/s);
				if (!match) throw new Error("monitor prompt has no event array");
				const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
				scripted.complete(input.opRef, JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "보고 완료" }))));
			},
		});
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		pipeline.submit(monitor.monitorId, "deploy.blocked", {});
		await Bun.sleep(250);
		expect(prompts).toHaveLength(1);
		expect(prompts[0]).toContain("Conversation language: Korean (ko)");
		expect(prompts[0]).not.toContain("Conversation language: English (en)");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor publication keeps the authoring language when the target locale changes mid-dispatch", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-language-race-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "en-then-ko-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "Please report the result here in English.",
			}),
		);
		const monitor = registry.add({
			name: "language-race-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
			burstPolicy: "serialize",
		});
		const prompts: string[] = [];
		const delivered: ChatMessagePayload[] = [];
		const note = "The deploy is blocked on release r-1.";
		const sessionPort = new ScriptedSessionPort({
			onSend: (input, scripted) => {
				prompts.push(input.text);
				// A Korean post arrives while the authoring turn is in flight, after
				// the prompt sampled English and before publication guards the note.
				database.transaction((tx) =>
					database.inbox.enqueue(tx, {
						messageId: "ko-human-late",
						originKey: originKey(target),
						originRefJson: JSON.stringify(target),
						body: "한국어로 다시 보고해 주세요.",
					}),
				);
				const events = JSON.parse(input.text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
				scripted.complete(input.opRef, JSON.stringify(events.map(({ eventId }) => ({ eventId, note }))));
			},
		});
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "deploy.blocked", {});
		expect(prompts[0]).toContain("Conversation language: English (en)");
		expect(delivered).toHaveLength(1);
		expect(delivered[0]?.text).toBe(note);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("stored-output recovery keeps the authoring language when the target locale changed", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-language-recovery-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "ko-after-authoring-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "ko-human-late",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
		const monitor = registry.add({
			name: "language-recovery-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
			burstPolicy: "serialize",
		});
		const eventId = crypto.randomUUID();
		const note = "The deploy is blocked on release r-1.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
		});
		const delivered: ChatMessagePayload[] = [];
		const sessionPort = new ScriptedSessionPort();
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.reconcile();
		expect(sessionPort.sends).toHaveLength(0);
		expect(delivered).toHaveLength(1);
		expect(delivered[0]?.text).toBe(note);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor publication withholds Korean prose bound for an English destination", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-en-guard-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "monitor-en-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "Please report the result here in English.",
			}),
		);
		const monitor = registry.add({
			name: "en-guard-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
			burstPolicy: "serialize",
		});
		const sessionPort = new ScriptedSessionPort({
			onSend: (input, scripted) => {
				const events = JSON.parse(input.text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
				scripted.complete(
					input.opRef,
					JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "요약을 한국어로 전달했습니다." }))),
				);
			},
		});
		const delivered: ChatMessagePayload[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.submitAwaitable(monitor.monitorId, "deploy.blocked", {});
		expect(delivered).toHaveLength(1);
		expect(delivered[0]?.text).toBe(EN_CATALOG["reply.withheld.language"]);
		expect(delivered[0]?.text).not.toContain("요약을");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("stored-output recovery revalidates against the current publication target after retargeting", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-language-retarget-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const firstTarget = { platform: "discord", kind: "channel", conversationId: "retarget-en-room" } as const;
		const retargeted = { platform: "discord", kind: "channel", conversationId: "retarget-ko-room" } as const;
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(firstTarget),
				originRefJson: JSON.stringify(firstTarget),
				body: "Please report the result here in English.",
			});
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(retargeted),
				originRefJson: JSON.stringify(retargeted),
				body: "한국어로 결과를 보고해 주세요.",
			});
		});
		const monitor = registry.add({
			name: "language-retarget-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: firstTarget,
			publication: { kind: "target", target: { origin: firstTarget } },
		});
		const eventId = crypto.randomUUID();
		const note = "The deploy is blocked on release r-1.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(firstTarget) }),
			);
		});
		registry.update({
			monitorId: monitor.monitorId,
			publication: { kind: "target", target: { origin: retargeted } },
		});
		const delivered: ChatMessagePayload[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.reconcile();
		expect(delivered).toHaveLength(1);
		expect(delivered[0]?.text).toBe(KO_CATALOG["reply.withheld.language"]);
		expect(delivered[0]?.text).not.toContain(note);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

for (const scenario of [
	{
		label: "mismatched",
		note: "요약을 한국어로 전달했습니다.",
		expected: EN_CATALOG["reply.withheld.language"],
	},
	{
		label: "matching",
		note: "The deploy is blocked on release r-1.",
		expected: "The deploy is blocked on release r-1.",
	},
]) {
	test(`pending pre-upgrade monitor outbox recovery replays a ${scenario.label}-language row through the language guard`, async () => {
		const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-pending-upgrade-${scenario.label}-`));
		try {
			const database = await Store.open(join(directory, "gateway.db"));
			const registry = new MonitorRegistry(database);
			const target = {
				platform: "discord",
				kind: "channel",
				conversationId: `pending-${scenario.label}-room`,
			} as const;
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: "en-human",
					originKey: originKey(target),
					originRefJson: JSON.stringify(target),
					body: "Please report the result here in English.",
				}),
			);
			const monitor = registry.add({
				name: `pending-upgrade-${scenario.label}`,
				trigger: { kind: "cron", schedule: "*/5 * * * *" },
				eventTypes: ["deploy.blocked"],
				reportTo: target,
				publication: { kind: "target", target: { origin: target } },
			});
			const eventId = crypto.randomUUID();
			const batchId = crypto.randomUUID();
			const deliveryId = crypto.randomUUID();
			const queued: ChatMessagePayload = {
				turnId: batchId,
				origin: target,
				role: "assistant",
				text: scenario.note,
				final: true,
				deliveryId,
			};
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "deploy.blocked",
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
				expect(database.monitors.authorFenced(tx, eventId, "", scenario.note, false)).toBe(true);
				database.core.metaSet(
					`monitor_language_contract:${eventId}`,
					JSON.stringify({ locale: "en", originKey: originKey(target) }),
				);
				database.monitors.eventUpdate(tx, eventId, "authored", batchId);
				expect(
					database.outbox.enqueue(tx, {
						deliveryId,
						turnId: batchId,
						originKey: originKey(target),
						payloadJson: JSON.stringify(queued),
					}),
				).toBe(true);
			});
			const delivery = new DeliveryService(database);
			const delivered: ChatMessagePayload[] = [];
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: new ScriptedSessionPort(),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery,
				emit: () => {},
				deliver: (payload) => delivered.push(payload),
			});
			await pipeline.reconcile();
			expect(delivered).toHaveLength(0);
			const rows = database.outbox.rows();
			expect(rows).toHaveLength(1);
			expect(rows[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
			const replayed = delivery.redeliveries();
			expect(replayed).toHaveLength(1);
			expect(replayed[0]?.deliveryId).toBe(deliveryId);
			expect(replayed[0]?.text).toBe(scenario.expected);
			if (scenario.label === "mismatched") expect(replayed[0]?.text).not.toContain(scenario.note);
			await pipeline.drain();
			database.close();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

for (const state of ["inflight", "failed_ambiguous"] as const) {
	test(`pending-delivery recovery leaves ${state} monitor deliveries untouched`, async () => {
		const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-untouched-${state}-`));
		try {
			const database = await Store.open(join(directory, "gateway.db"));
			const registry = new MonitorRegistry(database);
			const target = { platform: "discord", kind: "channel", conversationId: `untouched-${state}-room` } as const;
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: "en-human",
					originKey: originKey(target),
					originRefJson: JSON.stringify(target),
					body: "Please report the result here in English.",
				}),
			);
			const monitor = registry.add({
				name: `untouched-${state}`,
				trigger: { kind: "cron", schedule: "*/5 * * * *" },
				eventTypes: ["deploy.blocked"],
				reportTo: target,
				publication: { kind: "target", target: { origin: target } },
			});
			const eventId = crypto.randomUUID();
			const batchId = crypto.randomUUID();
			const deliveryId = crypto.randomUUID();
			const note = "요약을 한국어로 전달했습니다.";
			const queued: ChatMessagePayload = {
				turnId: batchId,
				origin: target,
				role: "assistant",
				text: note,
				final: true,
				deliveryId,
			};
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "deploy.blocked",
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
				expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
				database.monitors.eventUpdate(tx, eventId, "authored", batchId);
				expect(
					database.outbox.enqueue(tx, {
						deliveryId,
						turnId: batchId,
						originKey: originKey(target),
						payloadJson: JSON.stringify(queued),
					}),
				).toBe(true);
				if (state === "inflight") database.outbox.markInflight(tx, deliveryId);
				else database.outbox.fail(tx, deliveryId, true, "timeout");
			});
			const delivered: ChatMessagePayload[] = [];
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: new ScriptedSessionPort(),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				deliver: (payload) => delivered.push(payload),
			});
			await pipeline.reconcile();
			expect(delivered).toHaveLength(0);
			const rows = database.outbox.rows();
			expect(rows).toHaveLength(1);
			expect(rows[0]).toMatchObject({ delivery_id: deliveryId, state });
			expect(JSON.parse(rows[0]?.payload_json ?? "{}").text).toBe(note);
			await pipeline.drain();
			database.close();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

for (const mode of ["removed", "none"] as const) {
	test(`pending pre-upgrade monitor recovery withholds a violating row when the monitor is ${mode}`, async () => {
		const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-pending-absent-${mode}-`));
		try {
			const database = await Store.open(join(directory, "gateway.db"));
			const registry = new MonitorRegistry(database);
			const target = { platform: "discord", kind: "channel", conversationId: `absent-${mode}-room` } as const;
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: "en-human",
					originKey: originKey(target),
					originRefJson: JSON.stringify(target),
					body: "Please report the result here in English.",
				}),
			);
			const monitor = registry.add({
				name: `pending-absent-${mode}`,
				trigger: { kind: "cron", schedule: "*/5 * * * *" },
				eventTypes: ["deploy.blocked"],
				reportTo: target,
				publication: { kind: "target", target: { origin: target } },
			});
			const eventId = crypto.randomUUID();
			const batchId = crypto.randomUUID();
			const deliveryId = crypto.randomUUID();
			const note = "요약을 한국어로 전달했습니다.";
			const queued: ChatMessagePayload = {
				turnId: batchId,
				origin: target,
				role: "assistant",
				text: note,
				final: true,
				deliveryId,
			};
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "deploy.blocked",
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
				expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
				database.core.metaSet(
					`monitor_language_contract:${eventId}`,
					JSON.stringify({ locale: "en", originKey: originKey(target) }),
				);
				database.monitors.eventUpdate(tx, eventId, "authored", batchId);
				expect(
					database.outbox.enqueue(tx, {
						deliveryId,
						turnId: batchId,
						originKey: originKey(target),
						payloadJson: JSON.stringify(queued),
					}),
				).toBe(true);
			});
			if (mode === "removed") expect(registry.remove(monitor.monitorId)).toBe(true);
			else registry.update({ monitorId: monitor.monitorId, publication: { kind: "none" } });
			const delivery = new DeliveryService(database);
			const delivered: ChatMessagePayload[] = [];
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: new ScriptedSessionPort(),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery,
				emit: () => {},
				deliver: (payload) => delivered.push(payload),
			});
			await pipeline.reconcile();
			expect(delivered).toHaveLength(0);
			const rows = database.outbox.rows();
			expect(rows).toHaveLength(1);
			expect(rows[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
			const replayed = delivery.redeliveries();
			expect(replayed).toHaveLength(1);
			expect(replayed[0]?.origin).toEqual(target);
			expect(replayed[0]?.text).toBe(EN_CATALOG["reply.withheld.language"]);
			expect(replayed[0]?.text).not.toContain(note);
			await pipeline.drain();
			database.close();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("pending pre-upgrade recovery validates each note of a legacy mixed batch", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-mixed-batch-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "mixed-legacy-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
		const monitor = registry.add({
			name: "pending-mixed-batch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const violating = "これは日本語の要約です。";
		const safe = "배포 검증이 통과되어 변경 사항이 모두 정상적으로 반영되었습니다. ".repeat(3).trim();
		const payloadText = `${violating}\n${safe}`;
		const events = [violating, safe].map((note) => ({ eventId: crypto.randomUUID(), note }));
		const queued: ChatMessagePayload = {
			turnId: batchId,
			origin: target,
			role: "assistant",
			text: payloadText,
			final: true,
			deliveryId,
		};
		database.transaction((tx) => {
			for (const { eventId, note } of events) {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "deploy.blocked",
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
				expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
				database.core.metaSet(
					`monitor_language_contract:${eventId}`,
					JSON.stringify({ locale: "ko", originKey: originKey(target) }),
				);
				database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			}
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify(queued),
				}),
			).toBe(true);
		});
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		await pipeline.reconcile();
		const rows = database.outbox.rows();
		expect(rows).toHaveLength(1);
		expect(rows[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
		const replayed = delivery.redeliveries();
		expect(replayed).toHaveLength(1);
		expect(replayed[0]?.text).toBe(`${safe}\n${KO_CATALOG["reply.withheld.language"]}`);
		expect(replayed[0]?.text).not.toContain(violating);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("withholding a retargeted pending row clears current-target mentions", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-retarget-mentions-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const firstTarget = { platform: "discord", kind: "channel", conversationId: "retarget-old-room" } as const;
		const retargeted = { platform: "discord", kind: "channel", conversationId: "retarget-new-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(firstTarget),
				originRefJson: JSON.stringify(firstTarget),
				body: "Please report the result here in English.",
			}),
		);
		const monitor = registry.add({
			name: "pending-retarget-mentions",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: firstTarget,
			publication: { kind: "target", target: { origin: firstTarget } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		const queued: ChatMessagePayload = {
			turnId: batchId,
			origin: firstTarget,
			role: "assistant",
			text: note,
			final: true,
			deliveryId,
		};
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(firstTarget) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(firstTarget),
					payloadJson: JSON.stringify(queued),
				}),
			).toBe(true);
		});
		registry.update({
			monitorId: monitor.monitorId,
			publication: {
				kind: "target",
				target: { origin: retargeted, mentionUserIds: ["222222222222222222"] },
			},
		});
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		await pipeline.reconcile();
		const replayed = delivery.redeliveries();
		expect(replayed).toHaveLength(1);
		expect(replayed[0]?.origin).toEqual(firstTarget);
		expect(replayed[0]?.text).toBe(EN_CATALOG["reply.withheld.language"]);
		expect(replayed[0]?.text).not.toContain("<@222222222222222222>");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("withholding a pending legacy delivery detaches its change-only fact associations", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-facts-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "pending-facts-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "Please report the result here in English.",
			}),
		);
		const monitor = registry.add({
			name: "pending-facts",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		const queued: ChatMessagePayload = {
			turnId: batchId,
			origin: target,
			role: "assistant",
			text: note,
			final: true,
			deliveryId,
		};
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "changes",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.reserveMonitorFact(tx, deliveryId, monitor.monitorId, originKey(target), "build", "v1"),
			).toBe(true);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify(queued),
				}),
			).toBe(true);
		});
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		await pipeline.reconcile();
		expect(database.outbox.rows()[0]?.state).toBe("pending");
		const laterDeliveryId = crypto.randomUUID();
		const reservedAgain = database.transaction((tx) => {
			expect(database.outbox.confirm(tx, deliveryId)).toBe("transitioned");
			const reserved = database.outbox.reserveMonitorFact(
				tx,
				laterDeliveryId,
				monitor.monitorId,
				originKey(target),
				"build",
				"v1",
			);
			if (reserved)
				database.outbox.enqueue(tx, {
					deliveryId: laterDeliveryId,
					turnId: laterDeliveryId,
					originKey: originKey(target),
					payloadJson: "{}",
				});
			return reserved;
		});
		expect(reservedAgain).toBe(true);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("withholding a mixed legacy batch preserves safe-note fact associations", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-mixed-facts-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "mixed-facts-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
		const monitor = registry.add({
			name: "pending-mixed-facts",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const violating = "これは日本語の要約です。";
		const safe = "배포 검증이 통과되어 변경 사항이 모두 정상적으로 반영되었습니다. ".repeat(3).trim();
		const events = [
			{ eventId: crypto.randomUUID(), note: violating, factKey: "deploy", revision: "v1" },
			{ eventId: crypto.randomUUID(), note: safe, factKey: "build", revision: "v2" },
		];
		const queued: ChatMessagePayload = {
			turnId: batchId,
			origin: target,
			role: "assistant",
			text: `${violating}\n${safe}`,
			final: true,
			deliveryId,
		};
		database.transaction((tx) => {
			for (const { eventId, note, factKey, revision } of events) {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "changes",
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
				expect(database.monitors.authorFenced(tx, eventId, "", note, false, Date.now(), { factKey, revision })).toBe(
					true,
				);
				database.core.metaSet(
					`monitor_language_contract:${eventId}`,
					JSON.stringify({ locale: "ko", originKey: originKey(target) }),
				);
				database.monitors.eventUpdate(tx, eventId, "authored", batchId);
				expect(
					database.outbox.reserveMonitorFact(tx, deliveryId, monitor.monitorId, originKey(target), factKey, revision),
				).toBe(true);
			}
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify(queued),
				}),
			).toBe(true);
		});
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		await pipeline.reconcile();
		const replayed = delivery.redeliveries();
		expect(replayed).toHaveLength(1);
		expect(replayed[0]?.text).toBe(`${safe}\n${KO_CATALOG["reply.withheld.language"]}`);
		const reserveFresh = (factKey: string, revision: string) =>
			database.transaction((tx) => {
				const laterDeliveryId = crypto.randomUUID();
				const reserved = database.outbox.reserveMonitorFact(
					tx,
					laterDeliveryId,
					monitor.monitorId,
					originKey(target),
					factKey,
					revision,
				);
				if (reserved)
					database.outbox.enqueue(tx, {
						deliveryId: laterDeliveryId,
						turnId: laterDeliveryId,
						originKey: originKey(target),
						payloadJson: "{}",
					});
				return reserved;
			});
		expect(reserveFresh("deploy", "v1")).toBe(true);
		database.transaction((tx) => expect(database.outbox.confirm(tx, deliveryId)).toBe("transitioned"));
		expect(reserveFresh("build", "v2")).toBe(false);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("startup hello delivery sweep waits for monitor recovery validation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-startup-hello-race-"));
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const database = await Store.open(join(directory, "gateway.db"));
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "startup-race-room" } as const;
		const monitor = registry.add({
			name: "startup-race",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		const blockingEventId = crypto.randomUUID();
		const blockingOpRef = crypto.randomUUID();
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date(Date.now() - 1_000).toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
			database.monitors.eventCreate(tx, {
				eventId: blockingEventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date(Date.now() - 2_000).toISOString(),
			});
			database.monitors.eventUpdate(tx, blockingEventId, "failed_no_retry");
			database.monitors.failureRecord(tx, blockingEventId, "authoring_turn_unresolved", "authoring turn unresolved");
			database.core.metaSet(
				`monitor_authoring_turn:${blockingEventId}`,
				JSON.stringify({ sessionId: "startup-race-session", opRef: blockingOpRef, eventIds: [blockingEventId] }),
			);
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "startup-race-session" }),
			respond: async () => "[]",
		});
		let statusStarted = false;
		let releaseStatus!: () => void;
		const heldStatus = new Promise<void>((resolve) => {
			releaseStatus = resolve;
		});
		const baseStatus = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) => {
			if (input.opRef === blockingOpRef) {
				statusStarted = true;
				await heldStatus;
			}
			return await baseStatus(input);
		};
		const socketPath = join(directory, "gateway.sock");
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home: directory,
				gjc: { agentDir: join(directory, "agent") },
				configPath: join(directory, "config.json"),
				socketPath,
				dbPath: join(directory, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort,
			onStop: () => {},
			monitorStartup: async () => {},
		});
		for (let attempt = 0; attempt < 200 && !statusStarted; attempt++) await Bun.sleep(5);
		expect(statusStarted).toBe(true);
		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		socket = await Bun.connect({
			unix: socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "hello",
				payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
			})}\n`,
		);
		for (let attempt = 0; attempt < 200 && !frames.some((frame) => frame.type === "negotiated"); attempt++)
			await Bun.sleep(5);
		expect(frames.some((frame) => frame.type === "negotiated")).toBe(true);
		await Bun.sleep(80);
		expect(frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
		releaseStatus();
		let redelivered: Record<string, unknown> | undefined;
		for (let attempt = 0; attempt < 400; attempt++) {
			redelivered = frames.find((frame) => frame.type === "event" && frame.event === "chat.message");
			if (redelivered) break;
			await Bun.sleep(5);
		}
		expect(redelivered).toBeDefined();
		expect(redelivered?.payload).toMatchObject({
			deliveryId,
			origin: target,
			text: EN_CATALOG["reply.withheld.language"],
		});
	} finally {
		socket?.end();
		await server?.stop();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("unrelated pending reply replays and survives expiry while monitor recovery is delayed", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-unrelated-reply-race-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	let client: Awaited<ReturnType<typeof connectSocket>> | undefined;
	const originalReconcile = MonitorPropagator.prototype.reconcile;
	const gate = Promise.withResolvers<void>();
	let recoveryEntered = false;
	const reconcileSpy = spyOn(MonitorPropagator.prototype, "reconcile").mockImplementation(async function (
		this: MonitorPropagator,
	) {
		if (!recoveryEntered) {
			recoveryEntered = true;
			await gate.promise;
		}
		return originalReconcile.call(this);
	});
	const target = { platform: "discord", kind: "channel", conversationId: "unrelated-reply-race-room" } as const;
	const monitorDeliveryId = crypto.randomUUID();
	const monitorBatchId = crypto.randomUUID();
	const ordinaryDeliveryId = crypto.randomUUID();
	const ordinaryTurnId = crypto.randomUUID();
	const ordinaryReply = "Ordinary reply must not wait for monitor recovery.";
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "unrelated-reply-race",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", monitorBatchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId: monitorDeliveryId,
					turnId: monitorBatchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: monitorBatchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId: monitorDeliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
		});
		const socketPath = join(directory, "gateway.sock");
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home: directory,
				gjc: { agentDir: join(directory, "agent") },
				configPath: join(directory, "config.json"),
				socketPath,
				dbPath: join(directory, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "unrelated-reply-race-session" }),
				respond: async () => "[]",
			}),
			onStop: () => {},
			monitorStartup: async () => {},
			deliverySweepIntervalMs: 25,
			reconcileIntervalMs: 60_000,
		});
		await waitForCondition(() => recoveryEntered);
		const staleAt = new Date(Date.now() - (24 * 60 * 60_000 - 1_000)).toISOString();
		database.transaction((tx) => {
			expect(
				database.outbox.enqueue(tx, {
					deliveryId: ordinaryDeliveryId,
					turnId: ordinaryTurnId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: ordinaryTurnId,
						origin: target,
						role: "assistant",
						text: ordinaryReply,
						final: true,
						deliveryId: ordinaryDeliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
			database.core
				.groupDb("outbox")
				.prepare("UPDATE deliveries SET created_at = ? WHERE delivery_id = ?")
				.run(tx, staleAt, ordinaryDeliveryId);
		});
		client = await connectSocket(socketPath);
		client.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitForCondition(() => client!.frames.some((frame) => frame.type === "negotiated"));
		await waitForCondition(() =>
			client!.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload?.deliveryId === ordinaryDeliveryId,
			),
		);
		client.send({
			v: "0.1",
			type: "request",
			id: "confirm-ordinary",
			verb: "delivery.confirm",
			params: { deliveryId: ordinaryDeliveryId },
		});
		await waitForCondition(() => client!.frames.some((frame) => frame.id === "confirm-ordinary"));
		// Cross the 24-hour freshness limit while monitor recovery is still blocked.
		await Bun.sleep(1_200);
		expect(database.outbox.get(ordinaryDeliveryId)?.state).toBe("confirmed");
		expect(
			client.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload?.deliveryId === monitorDeliveryId,
			),
		).toBe(false);
		expect(database.outbox.get(monitorDeliveryId)?.state).toBe("pending");
		gate.resolve();
		await waitForCondition(() =>
			client!.frames.some(
				(frame) =>
					frame.type === "event" && frame.event === "chat.message" && frame.payload?.deliveryId === monitorDeliveryId,
			),
		);
		const monitorMessage = client.frames.find(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload?.deliveryId === monitorDeliveryId,
		);
		expect(monitorMessage?.payload?.text).toBe(EN_CATALOG["reply.withheld.language"]);
	} finally {
		gate.resolve();
		reconcileSpy.mockRestore();
		client?.socket.end();
		await server?.stop();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a concurrent reconcile caller waits for the active pass to validate pending deliveries", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-reconcile-overlap-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "reconcile-overlap-room" } as const;
		const monitor = registry.add({
			name: "reconcile-overlap",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		const blockingEventId = crypto.randomUUID();
		const blockingOpRef = crypto.randomUUID();
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "en-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "Please report the result here in English.",
			});
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date(Date.now() - 1_000).toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
			database.monitors.eventCreate(tx, {
				eventId: blockingEventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date(Date.now() - 2_000).toISOString(),
			});
			database.monitors.eventUpdate(tx, blockingEventId, "failed_no_retry");
			database.monitors.failureRecord(tx, blockingEventId, "authoring_turn_unresolved", "authoring turn unresolved");
			database.core.metaSet(
				`monitor_authoring_turn:${blockingEventId}`,
				JSON.stringify({ sessionId: "reconcile-overlap-session", opRef: blockingOpRef, eventIds: [blockingEventId] }),
			);
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "reconcile-overlap-session" }),
			respond: async () => "[]",
		});
		let statusStarted = false;
		let releaseStatus!: () => void;
		const heldStatus = new Promise<void>((resolve) => {
			releaseStatus = resolve;
		});
		const baseStatus = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) => {
			if (input.opRef === blockingOpRef) {
				statusStarted = true;
				await heldStatus;
			}
			return await baseStatus(input);
		};
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		const active = pipeline.reconcile();
		for (let attempt = 0; attempt < 200 && !statusStarted; attempt++) await Bun.sleep(5);
		expect(statusStarted).toBe(true);
		let secondSettled = false;
		const overlapping = pipeline.reconcile().then(() => {
			secondSettled = true;
		});
		await Bun.sleep(20);
		expect(secondSettled).toBe(false);
		releaseStatus();
		await Promise.all([active, overlapping]);
		expect(secondSettled).toBe(true);
		const rows = database.outbox.rows();
		expect(rows).toHaveLength(1);
		expect(JSON.parse(rows[0]?.payload_json ?? "{}").text).toBe(EN_CATALOG["reply.withheld.language"]);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("stdio monitor startup failure keeps pending delivery replay gated", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stdio-startup-fail-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const originalWrite = process.stdout.write;
	const frames: Array<Record<string, unknown>> = [];
	let buffered = "";
	let server: ReturnType<typeof startStdioServer> | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "stdio-startup-fail-room" } as const;
		const monitor = registry.add({
			name: "stdio-startup-fail",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
		});
		const stdinListeners = new Set(process.stdin.listeners("data"));
		process.stdout.write = ((chunk: unknown, ...args: unknown[]) => {
			const text = typeof chunk === "string" ? chunk : Buffer.from(chunk as Uint8Array).toString();
			const lines = `${buffered}${text}`.split("\n");
			buffered = lines.pop() ?? "";
			let consumed = false;
			for (const line of lines) {
				if (!line) continue;
				try {
					const frame = JSON.parse(line) as Record<string, unknown>;
					if (frame.v === "1.0" && typeof frame.type === "string") {
						frames.push(frame);
						consumed = true;
					}
				} catch {
					// Not a protocol frame; forward the original write below.
				}
			}
			if (consumed) {
				const callback = args.find((arg): arg is (error?: Error | null) => void => typeof arg === "function");
				callback?.(null);
				return true;
			}
			return (originalWrite as (...writeArgs: unknown[]) => boolean).call(process.stdout, chunk, ...args);
		}) as typeof process.stdout.write;
		server = startStdioServer({
			config: {
				schemaVersion: 1,
				home: directory,
				gjc: { agentDir: join(directory, "agent") },
				configPath: join(directory, "config.json"),
				socketPath: join(directory, "gateway.sock"),
				dbPath: join(directory, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "stdio-startup-fail-session" }),
				respond: async () => "[]",
			}),
			onStop: () => {},
			monitorStartup: async () => {
				throw new Error("monitor startup exploded");
			},
		});
		const listeners = process.stdin.listeners("data").filter((listener) => !stdinListeners.has(listener));
		expect(listeners).toHaveLength(1);
		(listeners[0] as (data: Buffer) => void).call(
			process.stdin,
			Buffer.from(
				`${JSON.stringify({
					v: "0.1",
					type: "hello",
					payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
				})}\n`,
			),
		);
		for (let attempt = 0; attempt < 200 && !frames.some((frame) => frame.type === "negotiated"); attempt++)
			await Bun.sleep(5);
		expect(frames.some((frame) => frame.type === "negotiated")).toBe(true);
		await Bun.sleep(80);
		expect(frames.filter((frame) => frame.type === "event" && frame.event === "chat.message")).toEqual([]);
		const rows = database.outbox.rows();
		expect(JSON.parse(rows[0]?.payload_json ?? "{}").text).toBe(note);
		await server.stop();
		server = undefined;
	} finally {
		process.stdout.write = originalWrite;
		await server?.stop();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("ops.redeliver waits for monitor recovery before requeueing a pending pre-upgrade payload", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-redeliver-gate-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	let client: Awaited<ReturnType<typeof connectSocket>> | undefined;
	const originalReconcile = MonitorPropagator.prototype.reconcile;
	const gate = Promise.withResolvers<void>();
	let recoveryEntered = false;
	const reconcileSpy = spyOn(MonitorPropagator.prototype, "reconcile").mockImplementation(async function (
		this: MonitorPropagator,
	) {
		if (!recoveryEntered) {
			recoveryEntered = true;
			await gate.promise;
		}
		return originalReconcile.call(this);
	});
	try {
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "redeliver-gate-room" } as const;
		const monitor = registry.add({
			name: "redeliver-gate",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
		});
		const socketPath = join(directory, "gateway.sock");
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home: directory,
				gjc: { agentDir: join(directory, "agent") },
				configPath: join(directory, "config.json"),
				socketPath,
				dbPath: join(directory, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "redeliver-gate-session" }),
				respond: async () => "[]",
			}),
			onStop: () => {},
			monitorStartup: async () => {},
		});
		await waitForCondition(() => recoveryEntered);
		client = await connectSocket(socketPath);
		client.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitForCondition(() => client!.frames.some((frame) => frame.type === "negotiated"));
		client.send({
			v: "0.1",
			type: "request",
			id: "redeliver-gated",
			verb: "ops.redeliver",
			params: { deliveryId },
		});
		await Bun.sleep(80);
		expect(client.frames.some((frame) => frame.id === "redeliver-gated")).toBe(false);
		expect(client.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
		expect(database.outbox.rows()[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
		expect(JSON.parse(database.outbox.rows()[0]?.payload_json ?? "{}").text).toBe(note);
		gate.resolve();
		await waitForCondition(() => client!.frames.some((frame) => frame.id === "redeliver-gated"));
		await waitForCondition(() =>
			client!.frames.some((frame) => frame.type === "event" && frame.event === "chat.message"),
		);
		const messages = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
		expect(messages.every((frame) => frame.payload?.deliveryId === deliveryId)).toBe(true);
		expect(messages.every((frame) => frame.payload?.text === EN_CATALOG["reply.withheld.language"])).toBe(true);
		expect(JSON.parse(database.outbox.rows()[0]?.payload_json ?? "{}").text).toBe(
			EN_CATALOG["reply.withheld.language"],
		);
	} finally {
		gate.resolve();
		reconcileSpy.mockRestore();
		client?.socket.end();
		await server?.stop();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a later successful reconciliation reopens the monitor replay gate for connected and new adapters", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-recovery-reopen-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	let firstClient: Awaited<ReturnType<typeof connectSocket>> | undefined;
	let secondClient: Awaited<ReturnType<typeof connectSocket>> | undefined;
	let allowSuccess = false;
	const originalReconcile = MonitorPropagator.prototype.reconcile;
	const reconcileSpy = spyOn(MonitorPropagator.prototype, "reconcile").mockImplementation(async function (
		this: MonitorPropagator,
	) {
		if (!allowSuccess) throw new Error("transient startup recovery failure");
		return originalReconcile.call(this);
	});
	try {
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "reopen-room" } as const;
		const monitor = registry.add({
			name: "reopen",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const note = "요약을 한국어로 전달했습니다.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.blocked",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(database.monitors.authorFenced(tx, eventId, "", note, false)).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "en", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
		});
		const socketPath = join(directory, "gateway.sock");
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home: directory,
				gjc: { agentDir: join(directory, "agent") },
				configPath: join(directory, "config.json"),
				socketPath,
				dbPath: join(directory, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "reopen-session" }),
				respond: async () => "[]",
			}),
			onStop: () => {},
			monitorStartup: async () => {},
			reconcileIntervalMs: 50,
		});
		await Bun.sleep(30);
		firstClient = await connectSocket(socketPath);
		firstClient.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitForCondition(() => firstClient!.frames.some((frame) => frame.type === "negotiated"));
		await Bun.sleep(30);
		expect(firstClient.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
		firstClient.send({
			v: "0.1",
			type: "request",
			id: "redeliver-failed",
			verb: "ops.redeliver",
			params: { deliveryId },
		});
		await waitForCondition(() => firstClient!.frames.some((frame) => frame.id === "redeliver-failed"));
		expect(firstClient.frames.find((frame) => frame.id === "redeliver-failed")?.error?.code).toBe("verb_failed");
		expect(firstClient.frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
		expect(database.outbox.rows()[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
		expect(JSON.parse(database.outbox.rows()[0]?.payload_json ?? "{}").text).toBe(note);
		allowSuccess = true;
		await waitForCondition(
			() => JSON.parse(database.outbox.rows()[0]?.payload_json ?? "{}").text === EN_CATALOG["reply.withheld.language"],
		);
		await waitForCondition(() =>
			firstClient!.frames.some((frame) => frame.type === "event" && frame.event === "chat.message"),
		);
		const firstMessages = firstClient.frames.filter(
			(frame) => frame.type === "event" && frame.event === "chat.message",
		);
		expect(firstMessages.every((frame) => frame.payload?.text === EN_CATALOG["reply.withheld.language"])).toBe(true);
		secondClient = await connectSocket(socketPath);
		secondClient.send({
			v: "0.1",
			type: "hello",
			payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
		});
		await waitForCondition(() => secondClient!.frames.some((frame) => frame.type === "negotiated"));
		await waitForCondition(() =>
			secondClient!.frames.some((frame) => frame.type === "event" && frame.event === "chat.message"),
		);
		expect(
			secondClient.frames.find((frame) => frame.type === "event" && frame.event === "chat.message")?.payload,
		).toMatchObject({ deliveryId, text: EN_CATALOG["reply.withheld.language"] });
	} finally {
		allowSuccess = true;
		reconcileSpy.mockRestore();
		firstClient?.socket.end();
		secondClient?.socket.end();
		await server?.stop();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("pending recovery preserves a single multiline persisted note and its fact reservation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-single-multiline-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const target = { platform: "discord", kind: "channel", conversationId: "single-multiline-room" } as const;
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
		const monitor = registry.add({
			name: "pending-single-multiline",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["changes"],
			changeOnlyPolicy: true,
			reportTo: target,
			publication: { kind: "target", target: { origin: target } },
		});
		const eventId = crypto.randomUUID();
		const batchId = crypto.randomUUID();
		const deliveryId = crypto.randomUUID();
		const safe = "배포 검증이 통과되어 변경 사항이 모두 정상적으로 반영되었습니다. ".repeat(5).trim();
		const violatingLine = "これは日本語の要約です。";
		const note = `${safe}\n${violatingLine}`;
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "changes",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			expect(
				database.monitors.authorFenced(tx, eventId, "", note, false, Date.now(), {
					factKey: "deploy",
					revision: "v1",
				}),
			).toBe(true);
			database.core.metaSet(
				`monitor_language_contract:${eventId}`,
				JSON.stringify({ locale: "ko", originKey: originKey(target) }),
			);
			database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			expect(
				database.outbox.reserveMonitorFact(tx, deliveryId, monitor.monitorId, originKey(target), "deploy", "v1"),
			).toBe(true);
			expect(
				database.outbox.enqueue(tx, {
					deliveryId,
					turnId: batchId,
					originKey: originKey(target),
					payloadJson: JSON.stringify({
						turnId: batchId,
						origin: target,
						role: "assistant",
						text: note,
						final: true,
						deliveryId,
					} satisfies ChatMessagePayload),
				}),
			).toBe(true);
		});
		const delivery = new DeliveryService(database);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort(),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery,
			emit: () => {},
		});
		await pipeline.reconcile();
		expect(database.outbox.rows()[0]).toMatchObject({ delivery_id: deliveryId, state: "pending" });
		expect(JSON.parse(database.outbox.rows()[0]?.payload_json ?? "{}").text).toBe(note);
		const reserveFresh = () =>
			database.transaction((tx) => {
				const laterDeliveryId = crypto.randomUUID();
				const reserved = database.outbox.reserveMonitorFact(
					tx,
					laterDeliveryId,
					monitor.monitorId,
					originKey(target),
					"deploy",
					"v1",
				);
				if (reserved)
					database.outbox.enqueue(tx, {
						deliveryId: laterDeliveryId,
						turnId: laterDeliveryId,
						originKey: originKey(target),
						payloadJson: "{}",
					});
				return reserved;
			});
		expect(reserveFresh()).toBe(false);
		database.transaction((tx) => expect(database.outbox.confirm(tx, deliveryId)).toBe("transitioned"));
		expect(reserveFresh()).toBe(false);
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a monitor's instruction reaches the authoring prompt and survives a store round-trip", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-instruction-"));
	try {
		const { database, registry, pipeline, prompts } = await harness(directory);
		const instruction = "Pull the deploy queue and post the oldest blocked release with its owner.";
		const monitor = registry.add({
			name: "deploy-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.blocked"],
			instruction,
		});
		expect(monitor.instruction).toBe(instruction);
		// Round-trip through the monitors table, not just the in-memory record.
		expect(registry.get(monitor.monitorId)?.instruction).toBe(instruction);

		pipeline.submit(monitor.monitorId, "deploy.blocked", { release: "r-1" });
		await Bun.sleep(250);
		expect(prompts).toHaveLength(1);
		const prompt = prompts[0]!;
		expect(prompt).toContain(instruction);
		// The instruction is the task to execute, directly after the execute-first
		// header and before the report rule and JSON-array response contract (#369).
		expect(
			prompt.startsWith(
				`${MONITOR_AUTHORING_HEADER}\nTask: ${instruction}\n${MONITOR_AUTHORING_REPORT_RULE}\nRespond ONLY with a JSON array`,
			),
		).toBe(true);
		expect(prompt).toContain('{"eventId","note"}');
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a monitor without an instruction gets no task segment", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-no-instruction-"));
	try {
		const { database, registry, pipeline, prompts } = await harness(directory);
		const monitor = registry.add({
			name: "plain",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
		});
		expect(monitor.instruction).toBeUndefined();
		expect(registry.get(monitor.monitorId)?.instruction).toBeUndefined();

		pipeline.submit(monitor.monitorId, "changed", { i: 1 });
		await Bun.sleep(250);
		expect(prompts).toHaveLength(1);
		// No instruction and no maintenance guidance for this event type: no
		// task segment at all.
		expect(
			prompts[0]!.startsWith(
				`${MONITOR_AUTHORING_HEADER}\n${MONITOR_AUTHORING_REPORT_RULE}\nRespond ONLY with a JSON array`,
			),
		).toBe(true);
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an instruction is prepended to the built-in maintenance guidance, not replacing it", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-both-"));
	try {
		const { database, registry, pipeline, prompts } = await harness(directory);
		const instruction = "Start from the newest daily capture only.";
		const monitor = registry.add({
			name: "canonicalize",
			trigger: { kind: "cron", schedule: "30 6 * * *" },
			eventTypes: ["memory.canonicalize"],
			instruction,
		});
		pipeline.submit(monitor.monitorId, "memory.canonicalize", {});
		await Bun.sleep(250);
		const prompt = prompts[0]!;
		expect(prompt).toContain(instruction);
		// Both present, instruction first.
		const maintenanceAt = prompt.indexOf("For memory.canonicalize events:");
		expect(maintenanceAt).toBeGreaterThan(prompt.indexOf(instruction));
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("instruction validation rejects non-strings and over-long text", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-invalid-"));
	try {
		const { database, registry } = await harness(directory);
		const base = {
			name: "bad",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
		} as const;
		expect(() => registry.add({ ...base, instruction: 42 as never })).toThrow("monitor instruction must be a string");
		expect(() => registry.add({ ...base, instruction: "x".repeat(MONITOR_INSTRUCTION_MAX_LENGTH + 1) })).toThrow(
			/at most 4000 characters/,
		);
		expect(() => registry.add({ ...base, eventTypes: ["broken/type"] })).toThrow("is not a valid origin segment");
		// Exactly at the bound is accepted, and a blank instruction normalises away.
		expect(registry.add({ ...base, instruction: "x".repeat(MONITOR_INSTRUCTION_MAX_LENGTH) }).instruction).toHaveLength(
			MONITOR_INSTRUCTION_MAX_LENGTH,
		);
		expect(registry.add({ ...base, instruction: "   " }).instruction).toBeUndefined();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor.add refuses an event type that cannot be an executing-session origin", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-eventtype-"));
	try {
		const { registry } = await harness(directory);
		const base = { trigger: { kind: "cron", schedule: "0 6 * * *" } as const };
		// Live: a 469-character "event type" that was really the whole instruction
		// registered fine and then every event died at dispatch with OriginRefError.
		const instruction = `gajaeway.runtime-feedback.daily.gaebal.channel-1470204268933022023.${"review-last-24h-runtime-operation.".repeat(14)}`;
		expect(instruction.length).toBeGreaterThan(256);
		expect(() => registry.add({ name: "too-long", eventTypes: [instruction], ...base })).toThrow(
			/not a valid origin segment/,
		);
		expect(() => registry.add({ name: "bad-chars", eventTypes: ["daily report/v2"], ...base })).toThrow(
			/not a valid origin segment/,
		);
		expect(registry.add({ name: "ok", eventTypes: ["townhall.report.8h+mention-1"], ...base }).eventTypes).toEqual([
			"townhall.report.8h+mention-1",
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("#180/#369: typed targets survive restart and echoed instructions retain appended findings", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-typed-target-"));
	try {
		const instruction =
			"Review the last 24 hours of runtime operation. Report actual friction, failures and latency with public-safe evidence only. Check existing issues before proposing a new one.";
		const channelTarget = {
			origin: { platform: "discord", kind: "channel", conversationId: "1470204268933022023" },
			mentionUserIds: ["1468532331001413743"],
		} as const;
		let monitorId: string;
		{
			const { database, registry } = await harness(directory);
			monitorId = registry.add({
				name: "runtime-feedback",
				trigger: { kind: "cron", schedule: "0 11 * * *" },
				eventTypes: ["gajaeway.runtime-feedback.daily"],
				instruction,
				channelTarget,
			}).monitorId;
			database.close();
		}
		// Gateway restart: a fresh database handle and registry over the same file.
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const restored = registry.get(monitorId)!;
		expect(restored.instruction).toBe(instruction);
		expect(restored.eventTypes).toEqual(["gajaeway.runtime-feedback.daily"]);
		expect(restored.channelTarget).toEqual(channelTarget);

		const prompts: string[] = [];
		const delivered: ChatMessagePayload[] = [];
		const note = `${instruction} Release blocked; issue #632 tracks the blocker.`;
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort({
				onSend: (input, scripted) => {
					prompts.push(input.text);
					const [event] = JSON.parse(input.text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
					scripted.complete(input.opRef, JSON.stringify([{ eventId: event!.eventId, note }]));
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		pipeline.submit(monitorId, "gajaeway.runtime-feedback.daily", { at: "2026-09-07T11:00:00.000Z" });
		await Bun.sleep(250);
		expect(prompts[0]!.startsWith(`${MONITOR_AUTHORING_HEADER}\nTask: ${instruction}\n`)).toBe(true);
		expect(delivered).toHaveLength(1);
		expect(delivered[0]!.origin).toEqual(channelTarget.origin);
		// The mention comes from the typed field, not from the author remembering it.
		expect(delivered[0]!.text).toBe(`<@1468532331001413743> ${note}`);
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("memory.debloat: the authoring turn sees the oversized memory files scanned at dispatch", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-debloat-"));
	try {
		const memory = join(directory, "memory");
		await mkdir(join(memory, "people"), { recursive: true });
		await writeFile(join(memory, "people", "big.md"), "x".repeat(501));
		await writeFile(join(memory, "people", "small.md"), "x".repeat(500));
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "memory-debloat",
			trigger: { kind: "cron", schedule: "15 4 * * *" },
			eventTypes: ["memory.debloat"],
		});
		const prompts: string[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: new ScriptedSessionPort({
				onSend: (input, scripted) => {
					prompts.push(input.text);
					const [event] = JSON.parse(input.text.match(/\[\{.*\]$/s)![0]) as Array<{ eventId: string }>;
					scripted.complete(input.opRef, JSON.stringify([{ eventId: event!.eventId, note: "[SILENT]" }]));
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			memoryDebloat: { root: memory, thresholdBytes: 500 },
		});
		pipeline.submit(monitor.monitorId, "memory.debloat", { at: "2026-10-22T04:15:00.000Z" });
		for (let i = 0; i < 100 && prompts.length === 0; i++) await Bun.sleep(10);
		const [event] = JSON.parse(prompts[0]!.match(/\[\{.*\]$/s)![0]) as Array<{ payload: unknown }>;
		expect(event!.payload).toEqual({
			at: "2026-10-22T04:15:00.000Z",
			thresholdBytes: 500,
			oversized: [{ path: "people/big.md", bytes: 501 }],
		});
		expect(prompts[0]).toContain("when oversized is empty the note is [SILENT]");
		await pipeline.drain();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("#632: dated contract-only notes are terminal and never delivered", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-contract-echo-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const instruction = RUNTIME_FEEDBACK_INSTRUCTION;
		const monitor = registry.add({
			name: "runtime-feedback",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: [RUNTIME_FEEDBACK_EVENT_TYPE],
			instruction,
			channelTarget: {
				origin: { platform: "discord", kind: "channel", conversationId: "1470204268933022023" },
				mentionUserIds: [],
			},
		});
		const delivered: ChatMessagePayload[] = [];
		const noteFixture = CONTRACT_ONLY_DAILY_NOTES.find(({ date }) => date === "2026-10-18");
		if (!noteFixture) throw new Error("10-18 regression note is missing");
		const note = noteFixture.note;
		const sessionPort = new ScriptedSessionPort({
			onSend: (input, scripted) => {
				const payload = input.text.match(/\[.*\]$/s)?.[0];
				if (!payload) throw new Error("monitor event payload is missing");
				const [event] = JSON.parse(payload) as Array<{ eventId: string }>;
				if (!event) throw new Error("monitor event is missing");
				scripted.complete(input.opRef, JSON.stringify([{ eventId: event.eventId, note }]));
			},
		});
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});

		pipeline.submit(monitor.monitorId, RUNTIME_FEEDBACK_EVENT_TYPE, {
			at: "2026-10-18T11:00:00.000Z",
		});
		await Bun.sleep(250);

		expect(delivered).toHaveLength(0);
		const [event] = database.monitors.eventRows(monitor.monitorId);
		expect(event?.stage).toBe("contract_unmet");
		expect(event && database.monitors.failure(event.event_id)?.code).toBe("authored_echo_suspected");
		expect(database.monitors.openCount()).toBe(0);
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("#369: reused event-tag text and copied numbers are not novel work evidence", () => {
	const instruction = "Review the last 24 hours and inspect issue #369.";
	expect(isAuthoredEchoSuspected(instruction, instruction)).toBe(true);
	expect(isAuthoredEchoSuspected(instruction, `What the run should do: ${instruction}`)).toBe(true);
	expect(isAuthoredEchoSuspected("runtime.feedback.daily", "Runtime feedback daily")).toBe(true);
	expect(isAuthoredEchoSuspected(instruction, `${instruction} #370`)).toBe(false);
	expect(
		isAuthoredEchoSuspected(
			"Review the last 24 hours of runtime activity and report blockers and failures.",
			"Review the last 24 hours of runtime activity and report blockers and failures. Release blocked.",
		),
	).toBe(true);
	expect(
		isAuthoredEchoSuspected(
			"Review the last 24 hours of runtime activity and report blockers and failures.",
			"Review the last 24 hours of runtime activity and report blockers and failures. Blockers remain.",
		),
	).toBe(true);
	expect(
		isAuthoredEchoSuspected(
			"Review the last 24 hours of runtime activity and report blockers and failures.",
			"Review the last 24 hours.",
		),
	).toBe(false);
});

test("#632: seven paraphrased daily notes are detected against the stored instruction and event contract", () => {
	// The issue quotes the 10-18 ending verbatim; the other entries represent the reported restatement shapes.
	for (const { date, note } of CONTRACT_ONLY_DAILY_NOTES) {
		expect(isAuthoredEchoSuspected(RUNTIME_FEEDBACK_INSTRUCTION, note, runtimeFeedbackEventContext(date))).toBe(true);
	}
});

test("#632: event types and timestamps cannot dilute a short instruction echo", () => {
	const context = {
		eventType: "backup.daily",
		eventId: "4afac2c1-bf4b-44e8-9db4-58c453764a8b",
		payload: { at: "2026-10-18T11:00:00.000Z" },
		firedAt: "2026-10-18T11:00:00.000Z",
	};
	expect(isAuthoredEchoSuspected("Check backups.", "backup daily 2026-10-18T11:00Z", context)).toBe(true);
	expect(isAuthoredEchoSuspected("Check backups.", "Check backups.", context)).toBe(true);
	expect(
		isAuthoredEchoSuspected(
			"Inspect release logs.",
			"This note only describes the event. It does not confirm that the review ran.",
			{ eventType: "deployment.audit" },
		),
	).toBe(true);
});

test("#632: copied payload values and URLs are not novel evidence", () => {
	const shared = { eventType: "deployment.daily" };
	expect(
		isAuthoredEchoSuspected("Check deployment.", "Check deployment for release r-1.", {
			...shared,
			payload: { release: "r-1" },
		}),
	).toBe(true);
	expect(
		isAuthoredEchoSuspected("Check deployment.", "Check deployment https://example.com/incident/42", {
			...shared,
			payload: { url: "https://example.com/incident/42" },
		}),
	).toBe(true);
	expect(
		isAuthoredEchoSuspected("Check deployment.", "Check deployment https://example.com/incident/43", {
			...shared,
			payload: { url: "https://example.com/incident/42" },
		}),
	).toBe(false);
	const countContext = { eventType: "deployment.daily", payload: { failures: 3 } };
	expect(isAuthoredEchoSuspected("Check deployment.", "Check deployment. Found 3 failures.", countContext)).toBe(true);
	expect(isAuthoredEchoSuspected("Check deployment.", "Check deployment. Found 4 failures.", countContext)).toBe(false);
});

test("#632: command prose is not evidence, while root files and keyed issue ids are", () => {
	const instruction =
		"Review the last 24 hours of runtime activity and report blockers, failures, latency, deploy status, error rates, public-safe evidence, and existing issues before proposing changes.";
	expect(isAuthoredEchoSuspected(instruction, `${instruction} Changed README.md.`)).toBe(false);
	expect(isAuthoredEchoSuspected(instruction, `${instruction} Opened OPS-123.`)).toBe(false);
	expect(
		isAuthoredEchoSuspected(
			"Review deployment daily.",
			"This note only describes the task and does not confirm work: running deployment review.",
			{ eventType: "deployment.daily" },
		),
	).toBe(true);
	expect(isAuthoredEchoSuspected(instruction, `${instruction} I did not run \`make test\`.`)).toBe(true);
	expect(isAuthoredEchoSuspected(instruction, "I did not inspect https://example.com/checks/42.")).toBe(true);
});

test("#632: reports with novel commands, PRs, SHAs, URLs, paths, or numeric results remain deliverable", () => {
	const reports = [
		"Ran bun test packages/gateway/test/monitor-instruction.test.ts: 12 tests passed and 0 failed.",
		"Opened PR #640 to add the missing event payload to the contract gate.",
		"Applied the fix in commit c534283180.",
		"Review evidence: https://github.com/Yeachan-Heo/gajae-way/pull/632/checks.",
		"Changed packages/gateway/src/monitors/compaction.ts and verified the new verdict.",
		"The monitor scan found 3 failures and 0 unresolved warnings.",
	];
	const context = runtimeFeedbackEventContext("2026-10-18");
	for (const note of reports) {
		expect(isAuthoredEchoSuspected(RUNTIME_FEEDBACK_INSTRUCTION, note, context)).toBe(false);
	}
	const longerInstruction =
		"Review the last 24 hours of runtime activity and report blockers, failures, latency, deploy status, error rates, public-safe evidence, and existing issues before proposing changes.";
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Ran make test: passed.`)).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Ran make: passed.`)).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Ran pytest: passed.`)).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Ran git commit -m "fix": passed.`)).toBe(
		false,
	);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Ran ./scripts/check: passed.`)).toBe(false);
	expect(
		isAuthoredEchoSuspected(
			longerInstruction,
			`${longerInstruction} Ran pytest: 12 tests passed. Did not run integration tests.`,
		),
	).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Queue depth is 17.`)).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Queue depth: 17.`)).toBe(false);
	expect(isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Latency was 450.`)).toBe(false);
	const numberedInstruction = `${longerInstruction} Check queue depth 17.`;
	expect(isAuthoredEchoSuspected(numberedInstruction, `${numberedInstruction} Queue depth is 17.`)).toBe(true);
	const differentNumberInstruction = `${longerInstruction} Check queue depth 16.`;
	expect(isAuthoredEchoSuspected(differentNumberInstruction, `${differentNumberInstruction} Queue depth is 17.`)).toBe(
		false,
	);
	expect(
		isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Queue depth is 17.`, {
			eventType: "report.daily",
			payload: { depth: 17 },
		}),
	).toBe(true);
	expect(
		isAuthoredEchoSuspected(longerInstruction, `${longerInstruction} Queue depth: 17.`, {
			eventType: "report.daily",
			payload: { depth: 17 },
		}),
	).toBe(true);
});

test("#180: mention targets are validated as platform ids", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-mention-invalid-"));
	try {
		const { database, registry } = await harness(directory);
		const base = {
			name: "bad",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
		} as const;
		const origin = { platform: "discord", kind: "channel", conversationId: "c1" } as const;
		for (const mentionUserIds of [["way-gajae>@everyone"], [""], "u1", [42]])
			expect(() =>
				registry.add({ ...base, channelTarget: { origin, mentionUserIds: mentionUserIds as never } }),
			).toThrow("monitor channelTarget.mentionUserIds");
		// A Slack id on a Discord target, and mentions on a platform without `<@id>`.
		expect(() => registry.add({ ...base, channelTarget: { origin, mentionUserIds: ["U0C2GSKTA6M"] } })).toThrow(
			"monitor channelTarget.mentionUserIds",
		);
		const telegram = { platform: "telegram", kind: "channel", conversationId: "-100" } as const;
		expect(() => registry.add({ ...base, channelTarget: { origin: telegram, mentionUserIds: ["1"] } })).toThrow(
			"not supported for telegram",
		);
		const slack = {
			origin: { platform: "slack", kind: "channel", conversationId: "C1" },
			mentionUserIds: ["U0C2GSKTA6M"],
		} as const;
		expect(registry.add({ ...base, channelTarget: slack }).channelTarget).toEqual(slack);
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
