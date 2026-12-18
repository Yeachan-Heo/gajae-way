import { describe, expect, test } from "bun:test";
import { TurnTracker } from "../src/turns";
import { buildMonitorConsequence, buildSnapshot, type ConsoleSnapshot } from "../src/view";
import { FIXED_NOW, MONITOR, MONITOR_SCHEDULE, monitorEvent, SESSIONS, STATUS } from "./fixture";

type Stub = { readonly request: (method: string, params?: unknown) => Promise<unknown>; readonly calls: string[] };

function stub(overrides: Record<string, unknown | (() => never)> = {}): Stub {
	const calls: string[] = [];
	const defaults: Record<string, unknown> = {
		"gateway.status": STATUS,
		"session.list": SESSIONS,
		"monitor.list": { monitors: [MONITOR], schedules: { [MONITOR.monitorId]: MONITOR_SCHEDULE } },
		"monitor.inspect": { monitor: MONITOR, schedule: MONITOR_SCHEDULE, recentEvents: [monitorEvent()] },
	};
	return {
		calls,
		request: async (method) => {
			calls.push(method);
			const answer = method in overrides ? overrides[method] : defaults[method];
			if (typeof answer === "function") return (answer as () => never)();
			if (answer === undefined) throw new Error(`unexpected verb ${method}`);
			return answer;
		},
	};
}

function snapshot(overrides?: Record<string, unknown | (() => never)>): Promise<ConsoleSnapshot> {
	const backend = stub(overrides);
	return buildSnapshot({
		request: backend.request,
		turns: new TurnTracker(() => FIXED_NOW.getTime()),
		now: () => FIXED_NOW,
	});
}

describe("status bar", () => {
	test("answers alive, sessions, working and needs-me in that order", async () => {
		const state = await snapshot();
		expect(state.status.fields).toMatchObject({
			alive: "alive 4d 6h",
			sessions: "2 sessions",
			working: "idle",
			attention: "nothing needs you",
			delivery: "deliveries clear",
			context: "3 unread · 287 expired · 12 truncated",
			profile: "profile v0.1",
		});
		expect(state.status.tone).toBe("ok");
	});

	test("functional readiness reason is visible and degrades the status row", async () => {
		const reason = "monitor_delivery: authoring_turn_failed (3 consecutive failures within 5m)";
		const state = await snapshot({
			"gateway.status": {
				...STATUS,
				readiness: {
					ready: false,
					state: "degraded",
					windowMs: 5 * 60_000,
					failureThreshold: 3,
					reason,
					failure: {
						category: "monitor_delivery",
						code: "authoring_turn_failed",
						detail: "monitor dispatch failed during request",
						at: "2026-08-27T14:02:31.000Z",
						origin: "monitor/eventtype/review.due/parent=monitor-1",
						consecutiveFailures: 3,
					},
				},
			},
		});
		expect(state.status).toMatchObject({
			tone: "danger",
			state: "degraded",
			fields: { readiness: reason },
			tones: { readiness: "danger" },
		});
	});

	test("missing readiness is shown as unreported without changing process liveness", async () => {
		const { readiness: _readiness, ...legacyStatus } = STATUS;
		const state = await snapshot({ "gateway.status": legacyStatus });
		expect(state.status).toMatchObject({
			tone: "ok",
			state: "alive",
			fields: { readiness: "not reported" },
			tones: { readiness: "muted" },
		});
	});

	test("carries no diagnostics: pid and schemaVersion are not glance-level facts", async () => {
		const state = await snapshot();
		const rendered = Object.values(state.status.fields).join(" ");
		expect(rendered).not.toContain("4242");
		expect(rendered).not.toContain("schemaVersion");
	});

	test("an unreachable gateway says so instead of showing a stale-looking alive", async () => {
		const state = await snapshot({
			"gateway.status": () => {
				throw new Error("gateway socket closed");
			},
		});
		expect(state.gateway).toEqual({ reachable: false, error: "gateway socket closed" });
		expect(state.status.fields.alive).toBe("gateway unreachable");
		expect(state.status.fields.profile).toBe("gateway socket closed");
		expect(state.status.tone).toBe("danger");
	});

	test("delivery pressure is stated with an age, not a bare count", async () => {
		const state = await snapshot({
			"gateway.status": {
				...STATUS,
				delivery: { pending: 2, oldestPendingAgeMs: 11 * 60_000, expired: 0, recentExpired: [], recentPending: [] },
			},
		});
		expect(state.status.fields.delivery).toBe("2 deliveries pending · oldest 11m");
		expect(state.status.fields.attention).toBe("⚠ 1 item needs you");
		expect(state.status.tone).toBe("danger");
	});

	test("expired count is visible in the status bar and raises attention", async () => {
		const state = await snapshot({
			"gateway.status": {
				...STATUS,
				delivery: {
					pending: 0,
					oldestPendingAgeMs: null,
					expired: 2,
					recentExpired: [
						{
							deliveryId: "delivery-1",
							originKey: "discord/channel/room",
							attempts: 5,
							expiredAt: "2026-08-27T14:00:00.000Z",
							lastError: "not_found",
						},
					],
					recentPending: [],
				},
			},
		});
		expect(state.status.fields.delivery).toBe("2 expired deliveries");
		expect(state.status.tone).toBe("danger");
		expect(state.attention.rows[0]?.fields.title).toBe("2 deliveries expired");
		expect(state.attention.rows[0]?.fields.detail).toBe("delivery-1 · discord/channel/room");
	});

	test("a gateway without a delivery ledger says the ledger is unreported, not zero", async () => {
		const state = await snapshot({ "gateway.status": { ...STATUS, delivery: undefined } });
		expect(state.status.fields.delivery).toBe("delivery ledger not reported");
		expect(state.status.tones?.delivery).toBe("muted");
	});
});

describe("panels", () => {
	test("every panel carries a designed note, never a blank box", async () => {
		const state = await snapshot();
		for (const panel of [state.attention, state.live, state.conversation, state.sessions, state.monitors]) {
			expect(panel.note.length).toBeGreaterThan(0);
			expect(["ready", "empty", "error", "blocked"]).toContain(panel.state);
		}
	});

	test("an empty attention queue is a designed sentence, not an absence", async () => {
		const state = await snapshot();
		expect(state.attention.state).toBe("empty");
		expect(state.attention.note).toBe("Nothing needs you.");
	});

	test("a failed read degrades one panel and leaves the rest correct", async () => {
		const state = await snapshot({
			"monitor.list": () => {
				throw new Error("monitor registry unavailable");
			},
		});
		expect(state.monitors.state).toBe("error");
		expect(state.monitors.note).toBe("monitor registry unavailable");
		expect(state.sessions.state).toBe("ready");
		expect(state.sessions.rows).toHaveLength(2);
	});

	test("an empty session list reads as a sentence", async () => {
		const state = await snapshot({ "session.list": { sessions: [] } });
		expect(state.sessions.state).toBe("empty");
		expect(state.sessions.note).toBe("No session has been opened yet.");
	});

	test("the conversation panel is blocked and names the gap rather than inventing data", async () => {
		const state = await snapshot();
		expect(state.conversation.state).toBe("blocked");
		expect(state.conversation.rows).toEqual([]);
		expect(state.conversation.gaps.map((gap) => gap.gap)).toEqual(["G2"]);
	});

	test("the live-work panel declares that it cannot backfill turns it did not witness", async () => {
		const state = await snapshot();
		expect(state.live.state).toBe("empty");
		expect(state.live.gaps.map((gap) => gap.gap)).toEqual(["G1", "G7"]);
	});
});

describe("session rows", () => {
	test("follows short byte-limited session pages to expose later sessions", async () => {
		const backend = stub();
		const rows = Array.from({ length: 5 }, (_, index) => ({
			...SESSIONS.sessions[0],
			origin: { platform: "discord", kind: "channel", conversationId: `c${index}` },
		}));
		const offsets: number[] = [];
		const state = await buildSnapshot({
			request: async (method, params) => {
				if (method !== "session.list") return backend.request(method, params);
				const { offset } = params as { offset: number };
				offsets.push(offset);
				return { total: rows.length, offset, sessions: rows.slice(offset, offset + 2) };
			},
			turns: new TurnTracker(() => FIXED_NOW.getTime()),
			now: () => FIXED_NOW,
		});
		expect(offsets).toEqual([0, 2, 4]);
		expect(state.sessions.state).toBe("ready");
		expect(state.sessions.rows.map((row) => row.key)).toEqual(
			rows.map((row) => `discord/channel/${row.origin.conversationId}`),
		);
		expect(state.status.fields.sessions).toBe("5 sessions");
	});

	test("labels a bounded or failed pagination snapshot as partial", async () => {
		const backend = stub();
		for (const fail of [false, true]) {
			const offsets: number[] = [];
			const state = await buildSnapshot({
				request: async (method, params) => {
					if (method !== "session.list") return backend.request(method, params);
					const { offset, limit } = params as { offset: number; limit: number };
					offsets.push(offset);
					if (fail && offset > 0) throw new Error("page unavailable");
					return {
						total: 1100,
						offset,
						sessions: Array.from({ length: Math.min(limit, 1100 - offset) }, (_, index) => ({
							...SESSIONS.sessions[0],
							origin: { platform: "discord", kind: "channel", conversationId: `c${offset + index}` },
						})),
					};
				},
				turns: new TurnTracker(() => FIXED_NOW.getTime()),
				now: () => FIXED_NOW,
			});
			expect(state.sessions.state).toBe("partial");
			expect(state.sessions.rows).toHaveLength(fail ? 500 : 1000);
			expect(state.sessions.note).toContain(fail ? "page unavailable" : "snapshot row limit");
			expect(state.sessions.note).toContain(fail ? "showing 500 of 1100" : "showing 1000 of 1100");
			expect(offsets).toEqual([0, 500]);
		}
	});
	test("origins are humanised structurally, never dumped verbatim", async () => {
		const state = await snapshot();
		expect(state.sessions.rows[0]?.fields.title).toBe("discord channel · 1493…5762");
		expect(state.sessions.rows[1]?.fields.title).toBe("loopback console");
	});

	test("the full origin key stays available as the row's identity", async () => {
		const state = await snapshot();
		expect(state.sessions.rows[0]?.key).toBe("discord/channel/1493635653441945762");
		expect(state.sessions.rows[0]?.ages?.activity).toBe(SESSIONS.sessions[0]?.lastActivityAt ?? "");
	});

	test("a session that never spoke says so rather than showing an epoch-zero age", async () => {
		const state = await snapshot();
		expect(state.sessions.rows[1]?.fields.activity).toBe("no activity yet");
		expect(state.sessions.rows[1]?.ages?.activity).toBeUndefined();
	});

	test("an origin the protocol copy does not know is still rendered, not fatal", async () => {
		// The running deployment already serves `work/task` origins, which this
		// branch's ORIGIN_PLATFORMS/ORIGIN_KINDS do not contain. A console that
		// 500s on one unfamiliar row is worse than one that names it plainly.
		const state = await snapshot({
			"session.list": {
				sessions: [
					{
						origin: { platform: "work", kind: "task", conversationId: "smoke-1" },
						createdAt: "2026-08-26T07:36:32.288Z",
						lastActivityAt: "2026-08-26T07:36:32.290Z",
						epoch: 0,
					},
				],
			},
		});
		expect(state.sessions.state).toBe("ready");
		expect(state.sessions.rows[0]?.fields.title).toBe("work task · smoke-1");
		expect(state.sessions.rows[0]?.key).toBe("work/task/smoke-1");
	});

	test("a row that cannot be projected degrades its own panel and keeps the others", async () => {
		const state = await snapshot({
			"monitor.list": {
				monitors: [
					{
						...MONITOR,
						get trigger(): never {
							throw new Error("corrupt trigger");
						},
					},
				],
				schedules: { [MONITOR.monitorId]: MONITOR_SCHEDULE },
			},
		});
		expect(state.monitors.state).toBe("error");
		expect(state.monitors.note).toBe("this panel could not be rendered: corrupt trigger");
		expect(state.sessions.state).toBe("ready");
		expect(state.status.fields.alive).toBe("alive 4d 6h");
	});
});

describe("monitor rows", () => {
	test("a cron is summarised as a sentence with a computed next fire", async () => {
		const state = await snapshot();
		const row = state.monitors.rows[0];
		expect(row?.fields.trigger).toBe("weekdays 08:30");
		expect(row?.fields.next).toMatch(/^in \d/);
		expect(row?.fields.next).toContain("2026-08-28 08:30:00 Asia/Seoul");
		expect(row?.fields.next).toContain("2026-08-27T23:30:00.000Z");
		expect(row?.fields.emits).toBe("review.due");
		expect(row?.fields.target).toBe("discord channel · 1493…5762");
		expect(row?.fields.outcome).toBe("✓ delivered");
		expect(row?.tone).toBe("ok");
	});
	test("renders standalone publication targets and publication modes on monitor rows", async () => {
		const target = MONITOR.channelTarget!;
		const cases = [
			{
				monitor: { ...MONITOR, channelTarget: null, publication: { kind: "target" as const, target } },
				expected: "target — discord channel · 1493…5762",
			},
			{
				monitor: { ...MONITOR, channelTarget: null, publication: { kind: "none" as const } },
				expected: "none — no external publication",
			},
			{
				monitor: { ...MONITOR, channelTarget: null, publication: { kind: "owner" as const } },
				expected: "owner — configured owner target",
			},
		];
		for (const { monitor, expected } of cases) {
			const state = await snapshot({
				"monitor.list": { monitors: [monitor], schedules: { [MONITOR.monitorId]: MONITOR_SCHEDULE } },
				"monitor.inspect": { monitor, schedule: MONITOR_SCHEDULE, recentEvents: [] },
			});
			expect(state.monitors.rows[0]?.fields.target).toBe(expected);
		}
	});

	test("a protocol-recovered delivery is marked eventual and its latency is an impact proxy", async () => {
		const state = await snapshot({
			"monitor.inspect": {
				monitor: MONITOR,
				schedule: MONITOR_SCHEDULE,
				recentEvents: [
					monitorEvent({
						stage: "delivered",
						recovery: {
							protocolFailures: [],
							firstFailedAt: "2026-08-27T23:00:00.000Z",
							deliveredAt: "2026-08-27T23:01:00.000Z",
							recoveryLatencyMs: 60_000,
							dispatchAttempts: 2,
						},
					}),
				],
			},
		});
		expect(state.monitors.rows[0]?.fields.outcome).toBe(
			"✓ eventually delivered after protocol failure · recovery latency 60000ms (impact proxy)",
		);
		expect(state.monitors.rows[0]?.tone).toBe("warn");
	});

	test("next-fire text comes from the list schedule projection, not the monitor or inspect result", async () => {
		const listedSchedule = {
			effectiveTimezone: "Europe/Paris",
			nextFireAt: { local: "2026-08-28 09:15:00", utc: "2026-08-28T07:15:00.000Z" },
		};
		const inspectedSchedule = {
			effectiveTimezone: "America/Los_Angeles",
			nextFireAt: { local: "2026-08-28 01:00:00", utc: "2026-08-28T08:00:00.000Z" },
		};
		const state = await snapshot({
			"monitor.list": { monitors: [MONITOR], schedules: { [MONITOR.monitorId]: listedSchedule } },
			"monitor.inspect": { monitor: MONITOR, schedule: inspectedSchedule, recentEvents: [monitorEvent()] },
		});
		expect(state.monitors.rows[0]?.fields.next).toContain("2026-08-28 09:15:00 Europe/Paris");
		expect(state.monitors.rows[0]?.fields.next).toContain("2026-08-28T07:15:00.000Z");
		expect(state.monitors.rows[0]?.fields.next).not.toContain("America/Los_Angeles");
		expect(MONITOR).not.toHaveProperty("nextFireAt");
	});

	test("a missing list schedule projection is reported as unavailable", async () => {
		const state = await snapshot({ "monitor.list": { monitors: [MONITOR], schedules: {} } });
		expect(state.monitors.rows[0]?.fields.next).toBe("schedule unavailable");
	});

	test("next-fire text comes from the list schedule projection, not the monitor or inspect result", async () => {
		const listedSchedule = {
			effectiveTimezone: "Europe/Paris",
			nextFireAt: { local: "2026-08-28 09:15:00", utc: "2026-08-28T07:15:00.000Z" },
		};
		const inspectedSchedule = {
			effectiveTimezone: "America/Los_Angeles",
			nextFireAt: { local: "2026-08-28 01:00:00", utc: "2026-08-28T08:00:00.000Z" },
		};
		const state = await snapshot({
			"monitor.list": { monitors: [MONITOR], schedules: { [MONITOR.monitorId]: listedSchedule } },
			"monitor.inspect": { monitor: MONITOR, schedule: inspectedSchedule, recentEvents: [monitorEvent()] },
		});
		expect(state.monitors.rows[0]?.fields.next).toContain("2026-08-28 09:15:00 Europe/Paris");
		expect(state.monitors.rows[0]?.fields.next).toContain("2026-08-28T07:15:00.000Z");
		expect(state.monitors.rows[0]?.fields.next).not.toContain("America/Los_Angeles");
		expect(MONITOR).not.toHaveProperty("nextFireAt");
	});

	test("a missing list schedule projection is reported as unavailable", async () => {
		const state = await snapshot({ "monitor.list": { monitors: [MONITOR], schedules: {} } });
		expect(state.monitors.rows[0]?.fields.next).toBe("schedule unavailable");
	});

	test("a disabled monitor says it will not fire instead of showing a next time", async () => {
		const state = await snapshot({
			"monitor.list": {
				monitors: [{ ...MONITOR, enabled: false }],
				schedules: { [MONITOR.monitorId]: MONITOR_SCHEDULE },
			},
			"monitor.inspect": {
				monitor: { ...MONITOR, enabled: false },
				schedule: MONITOR_SCHEDULE,
				recentEvents: [monitorEvent()],
			},
		});
		expect(state.monitors.rows[0]?.fields.next).toBe("paused — will not fire");
		expect(state.monitors.rows[0]?.state).toBe("disabled");
	});

	test("a non-cron monitor remains on demand without schedule metadata", async () => {
		const monitor = { ...MONITOR, trigger: { kind: "webhook" as const, route: "incoming" } };
		const schedule = { effectiveTimezone: null, nextFireAt: null };
		const state = await snapshot({
			"monitor.list": { monitors: [monitor], schedules: { [monitor.monitorId]: schedule } },
			"monitor.inspect": { monitor, schedule, recentEvents: [monitorEvent()] },
		});
		expect(state.monitors.rows[0]?.fields.next).toBe("on demand");
	});

	test("a monitor that never fired says so rather than showing a bogus outcome", async () => {
		const state = await snapshot({
			"monitor.inspect": { monitor: MONITOR, schedule: MONITOR_SCHEDULE, recentEvents: [] },
		});
		expect(state.monitors.rows[0]?.fields.outcome).toBe("◌ never fired");
		expect(state.monitors.rows[0]?.fields.outcomeAge).toBe("—");
	});

	test("a monitor whose events could not be read admits it instead of claiming health", async () => {
		const state = await snapshot({
			"monitor.inspect": () => {
				throw new Error("nope");
			},
		});
		expect(state.monitors.rows[0]?.fields.outcome).toBe("◌ events unread");
	});

	test("a failed last event colours the row danger", async () => {
		const state = await snapshot({
			"monitor.inspect": {
				monitor: MONITOR,
				schedule: MONITOR_SCHEDULE,
				recentEvents: [monitorEvent({ stage: "failed" })],
			},
		});
		expect(state.monitors.rows[0]?.tone).toBe("danger");
		expect(state.monitors.rows[0]?.fields.outcome).toBe("✕ failed");
	});
});

describe("raw results", () => {
	test("the raw protocol payloads exist, but only under the raw key", async () => {
		const state = await snapshot();
		expect(Object.keys(state.raw)).toEqual(["gateway.status", "session.list", "monitor.list"]);
		const surfaces = JSON.stringify([state.status, state.attention, state.live, state.sessions, state.monitors]);
		expect(surfaces).not.toContain("schemaVersion");
		expect(surfaces).not.toContain("4242");
	});
});

describe("buildMonitorConsequence", () => {
	test("names the target and its real facts, computed from a live read", async () => {
		const backend = stub();
		const consequence = await buildMonitorConsequence(
			backend.request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "This cannot be undone." },
			FIXED_NOW,
		);
		expect(consequence.targetName).toBe("weekday-review");
		expect(consequence.headline).toBe("Remove a monitor: weekday-review");
		expect(consequence.facts.map((fact) => fact.label)).toEqual(["Fires", "Emits", "Posts to", "History", "State"]);
		expect(consequence.warning).toBe("This cannot be undone.");
		// The button restates what it will act on, in the imperative.
		expect(consequence.actionLabel).toBe("Remove weekday-review");
		expect(backend.calls).toEqual(["monitor.inspect"]);
	});

	test("counts only the last seven days, and says when the count is bounded", async () => {
		const old = monitorEvent({
			eventId: "old",
			firedAt: new Date(FIXED_NOW.getTime() - 30 * 86_400_000).toISOString(),
		});
		const consequence = await buildMonitorConsequence(
			stub({
				"monitor.inspect": {
					monitor: MONITOR,
					schedule: MONITOR_SCHEDULE,
					recentEvents: [monitorEvent(), old],
				},
			}).request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "gone" },
			FIXED_NOW,
		);
		expect(consequence.facts.find((fact) => fact.label === "History")?.value).toContain(
			"fired 1 time in the last 7 days",
		);
		// A wall clock, not a raw ISO string: no primary surface prints serialisation.
		expect(consequence.facts.find((fact) => fact.label === "History")?.value).toMatch(
			/last \d{4}-\d{2}-\d{2} \d{2}:\d{2}$/,
		);
	});

	test("a monitor with no recent events says nothing fired rather than omitting the row", async () => {
		const consequence = await buildMonitorConsequence(
			stub({ "monitor.inspect": { monitor: MONITOR, schedule: MONITOR_SCHEDULE, recentEvents: [] } }).request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "gone" },
			FIXED_NOW,
		);
		expect(consequence.facts.find((fact) => fact.label === "History")?.value).toBe("no events in the last 7 days");
	});

	test("a monitor with no channel target says nowhere, not an empty cell", async () => {
		const consequence = await buildMonitorConsequence(
			stub({
				"monitor.inspect": {
					monitor: { ...MONITOR, channelTarget: null },
					schedule: MONITOR_SCHEDULE,
					recentEvents: [],
				},
			}).request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "gone" },
			FIXED_NOW,
		);
		expect(consequence.facts.find((fact) => fact.label === "Posts to")?.value).toBe("nowhere — no channel target");
	});

	test("renders a standalone publication target instead of no channel target", async () => {
		const target = MONITOR.channelTarget!;
		const consequence = await buildMonitorConsequence(
			stub({
				"monitor.inspect": {
					monitor: {
						...MONITOR,
						channelTarget: null,
						publication: { kind: "target", target },
					},
					schedule: MONITOR_SCHEDULE,
					recentEvents: [],
				},
			}).request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "gone" },
			FIXED_NOW,
		);
		expect(consequence.facts.find((fact) => fact.label === "Posts to")?.value).toBe(
			"target — discord channel · 1493…5762",
		);
	});

	test("renders publication:none without falling back to the channel target text", async () => {
		const consequence = await buildMonitorConsequence(
			stub({
				"monitor.inspect": {
					monitor: { ...MONITOR, channelTarget: null, publication: { kind: "none" } },
					schedule: MONITOR_SCHEDULE,
					recentEvents: [],
				},
			}).request,
			MONITOR.monitorId,
			{ summary: "Remove a monitor", action: "Remove", consequence: "gone" },
			FIXED_NOW,
		);
		expect(consequence.facts.find((fact) => fact.label === "Posts to")?.value).toBe("none — no external publication");
	});
});
