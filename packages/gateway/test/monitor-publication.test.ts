import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type MonitorPublication, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const owner: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-owner" };
const external: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-target" };
const internal: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-report" };
const note = "Release r-42 passed verification and merged.";
const publications: readonly MonitorPublication[] = [
	{ kind: "none" },
	{ kind: "owner" },
	{ kind: "target", target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] } },
];

function eventsFromPrompt(text: string): Array<{ eventId: string }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string }>;
}

async function exercisePublication(options: {
	publication: MonitorPublication;
	hasOwner: boolean;
	hasReportTo: boolean;
	silent: boolean;
	reopen?: boolean;
	legacyRecord?: boolean;
	replaceLegacyTarget?: boolean;
}) {
	const { publication, hasOwner, hasReportTo, silent, reopen } = options;
	// A record without publication falls back to channelTarget; this add form omits
	// reportTo, so the channel-following default reports internally to that channel.
	const legacyChannelTarget = options.legacyRecord && publication.kind === "target" ? publication.target : undefined;
	const expectedReportTo = hasReportTo ? internal : legacyChannelTarget?.origin;
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-publication-"));
	const path = join(home, "gateway.db");
	let database = await Store.open(path);
	let propagator: MonitorPropagator | undefined;
	try {
		let registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "publication-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["publication.completed"],
			burstPolicy: "serialize",
			...(options.replaceLegacyTarget
				? { channelTarget: { origin: owner, mentionUserIds: ["345678901234567890"] } }
				: legacyChannelTarget
					? { channelTarget: legacyChannelTarget }
					: { publication }),
			...(hasReportTo ? { reportTo: internal } : {}),
		});
		if (options.replaceLegacyTarget) registry.update({ monitorId: monitor.monitorId, publication });
		if (reopen) {
			const schemaVersion = database.schemaVersion;
			database.close();
			database = await Store.open(path);
			expect(database.schemaVersion).toBe(schemaVersion);
			registry = new MonitorRegistry(database);
		}

		if (options.legacyRecord) {
			const get = registry.get.bind(registry);
			registry.get = (id) => {
				const record = get(id);
				return record && { ...record, publication: undefined };
			};
		}
		const delivered: ChatMessagePayload[] = [];
		const notifications: string[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "publication-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: silent ? "Checked; nothing to deliver." : note,
						deliver: !silent,
					})),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
			...(hasOwner ? { ownerTarget: { origin: owner } } : {}),
		});

		const eventId = await propagator.submitAwaitable(monitor.monitorId, "publication.completed", { release: "r-42" });
		const destination = silent
			? undefined
			: publication.kind === "target"
				? external
				: publication.kind === "owner" && hasOwner
					? owner
					: undefined;
		expect(database.monitors.eventGet(eventId)?.stage).toBe(destination ? "authored" : "authored_no_delivery");
		const ledger = database.outbox.rows();
		expect(ledger).toHaveLength(destination ? 1 : 0);
		expect(delivered).toHaveLength(destination ? 1 : 0);
		if (destination) {
			const text = publication.kind === "target" ? `<@123456789012345678> <@234567890123456789> ${note}` : note;
			expect(delivered[0]).toMatchObject({ origin: destination, text, role: "assistant", final: true });
			expect(ledger[0]).toMatchObject({
				origin_key: originKey(destination),
				delivery_id: delivered[0]?.deliveryId,
				state: "inflight",
			});
			if (!ledger[0]) throw new Error("missing delivery");
			expect(JSON.parse(ledger[0].payload_json)).toEqual(delivered[0]);
		}

		const reportTarget = silent ? undefined : expectedReportTo;
		if (reportTarget) {
			const report = database.inbox.pendingOldest(originKey(reportTarget));
			expect(report).toMatchObject({
				message_id: `monitor-report:${eventId}`,
				source: "lane_report",
				origin_key: originKey(reportTarget),
				origin_ref_json: JSON.stringify(reportTarget),
				state: "pending",
			});
			expect(report?.body).toBe(
				`Monitor "publication-watch" result for publication.completed (${eventId}):\n\n${note}`,
			);
			expect(notifications).toEqual([originKey(reportTarget)]);
		} else {
			expect(database.inbox.pendingByOrigin()).toEqual([]);
			expect(notifications).toEqual([]);
		}
		for (const origin of [owner, external, internal]) {
			if (reportTarget && originKey(origin) === originKey(reportTarget)) continue;
			expect(database.inbox.pendingOldest(originKey(origin))).toBeUndefined();
		}
		expect(registry.get(monitor.monitorId)?.publication).toEqual(options.legacyRecord ? undefined : publication);
		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(expectedReportTo);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
}

for (const publication of publications) {
	for (const hasOwner of [false, true]) {
		for (const hasReportTo of [false, true]) {
			for (const silent of [false, true]) {
				test(`publication:${publication.kind}, owner:${hasOwner}, reportTo:${hasReportTo}, silent:${silent}`, async () => {
					await exercisePublication({ publication, hasOwner, hasReportTo, silent });
				});
			}
		}
	}
}

test("replacing a legacy target delivers only the new publication's mentions after reopen", async () => {
	await exercisePublication({
		publication: {
			kind: "target",
			target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] },
		},
		hasOwner: true,
		hasReportTo: true,
		silent: false,
		replaceLegacyTarget: true,
		reopen: true,
	});
});

test("records without publication use the channel and mentions instead of the owner", async () => {
	await exercisePublication({
		publication: {
			kind: "target",
			target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] },
		},
		hasOwner: true,
		hasReportTo: false,
		silent: false,
		legacyRecord: true,
	});
});

test("publication:none survives reopen and remains internal-only with an owner configured", async () => {
	await exercisePublication({
		publication: { kind: "none" },
		hasOwner: true,
		hasReportTo: true,
		silent: false,
		reopen: true,
	});
});
