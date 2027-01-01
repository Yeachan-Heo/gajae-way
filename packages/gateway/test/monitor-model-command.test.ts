import { describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { preparePromptImages } from "@gajae-gateway/images";
import { type MonitorRecord, monitorSessionOrigin, originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, monitorPendingSessionResetKey } from "../src/monitors/registry";
import { applyMonitorModelCommand } from "../src/server/monitor-model-command";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

const OWNER_ID = "UOWNER";
const OWNER_DM = { platform: "slack", kind: "dm", conversationId: "D-owner", peerId: OWNER_ID } as const;

async function withRegistry<T>(
	records: Array<{ name: string; model?: string | { preset: string } }>,
	body: (context: { registry: MonitorRegistry; monitors: MonitorRecord[]; agentDir: string }) => Promise<T>,
): Promise<T> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-command-unit-"));
	let database: Store | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitors: MonitorRecord[] = [];
		for (const record of records) {
			monitors.push(
				registry.add({
					name: record.name,
					trigger: { kind: "cron", schedule: "0 9 * * *" },
					eventTypes: [`event.${record.name.replace(/[^A-Za-z0-9_.:-]/g, "-")}`],
					enabled: false,
					...(record.model ? { model: record.model } : {}),
				}),
			);
		}
		const agentDir = join(home, "agent");
		await Bun.write(join(agentDir, "models.yml"), "profiles:\n  cheap-fast: {}\n  frontier-heavy: {}\n");
		return await body({ registry, monitors, agentDir });
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
}

describe("applyMonitorModelCommand", () => {
	test("shows the monitor's model (or default model) and the available choices", async () => {
		await withRegistry([{ name: "hourly-digest", model: "z-ai/glm-5.3" }, { name: "plain" }], async (ctx) => {
			const overridden = await applyMonitorModelCommand("/monitor model hourly-digest", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			expect(overridden.text).toContain("hourly-digest");
			expect(overridden.text).toContain("z-ai/glm-5.3");
			expect(overridden.text).toContain("cheap-fast");
			expect(overridden.text).toContain("frontier-heavy");
			expect(overridden.text).toContain("base");
			expect(overridden.changed).toBeUndefined();

			const plain = await applyMonitorModelCommand(`/monitor model ${ctx.monitors[1]?.monitorId}`, {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			expect(plain.text).toContain("default model");
		});
	});

	test("show omits the private choice inventory in shared origins", async () => {
		await withRegistry([{ name: "hourly-digest", model: "z-ai/glm-5.3" }], async (ctx) => {
			const outcome = await applyMonitorModelCommand("/monitor model hourly-digest", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
				sharedOrigin: true,
			});
			expect(outcome.text).toContain("hourly-digest");
			expect(outcome.text).toContain("z-ai/glm-5.3");
			expect(outcome.text).not.toContain("choices");
			expect(outcome.text).not.toContain("cheap-fast");
			expect(outcome.text).not.toContain("frontier-heavy");
			expect(outcome.text).not.toContain("base");
		});
	});

	test("tracks effective model change and requests session recreation only when clearing to an unconfigured default", async () => {
		await withRegistry([{ name: "hourly-digest", model: { preset: "frontier-heavy" } }], async (ctx) => {
			const monitorId = ctx.monitors[0]?.monitorId as string;
			const unchanged = await applyMonitorModelCommand("/monitor model hourly-digest default", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "frontier-heavy" },
			});
			expect(unchanged.changed?.monitorId).toBe(monitorId);
			expect(unchanged.effectiveModelChanged).toBeUndefined();
			expect(unchanged.recreateSessions).toBeUndefined();

			ctx.registry.update({ monitorId, model: { preset: "frontier-heavy" } });
			const cleared = await applyMonitorModelCommand("/monitor model hourly-digest default", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(cleared.effectiveModelChanged).toBe(true);
			expect(cleared.recreateSessions?.monitorId).toBe(monitorId);
		});
	});

	test("sets a preset using the registry update path", async () => {
		await withRegistry([{ name: "hourly-digest" }], async (ctx) => {
			const monitorId = ctx.monitors[0]?.monitorId;
			const outcome = await applyMonitorModelCommand("/monitor model hourly-digest cheap-fast", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			expect(outcome.text).toContain("hourly-digest");
			expect(outcome.text).toContain("default model");
			expect(outcome.text).toContain("preset cheap-fast");
			expect(outcome.changed?.monitorId).toBe(monitorId);
			expect(ctx.registry.get(monitorId as string)?.model).toEqual({ preset: "cheap-fast" });

			const toSelector = await applyMonitorModelCommand("/monitor model hourly-digest z-ai/glm-5.3", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(toSelector.text).toContain("preset cheap-fast");
			expect(toSelector.text).toContain("z-ai/glm-5.3");
			expect(ctx.registry.get(monitorId as string)?.model).toBe("z-ai/glm-5.3");
		});
	});

	test("default clears the model override and returns to the default model", async () => {
		await withRegistry([{ name: "hourly-digest", model: { preset: "frontier-heavy" } }], async (ctx) => {
			const outcome = await applyMonitorModelCommand("/monitor model hourly-digest default", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(outcome.text).toContain("preset frontier-heavy");
			expect(outcome.text).toContain("default model");
			expect(ctx.registry.get(ctx.monitors[0]?.monitorId as string)?.model).toBeUndefined();
		});
	});

	test("an ambiguous name changes nothing and lists candidate ids", async () => {
		await withRegistry([{ name: "digest" }, { name: "digest" }], async (ctx) => {
			const before = ctx.registry.list();
			const show = await applyMonitorModelCommand("/monitor model digest", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(show.changed).toBeUndefined();
			for (const monitor of ctx.monitors) expect(show.text).toContain(monitor.monitorId);
			const set = await applyMonitorModelCommand("/monitor model digest cheap-fast", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(set.changed).toBeUndefined();
			for (const monitor of ctx.monitors) expect(set.text).toContain(monitor.monitorId);
			expect(ctx.registry.list()).toEqual(before);
		});
	});

	test("an unknown monitor name or id is reported without changing anything", async () => {
		await withRegistry([{ name: "hourly-digest" }], async (ctx) => {
			const show = await applyMonitorModelCommand("/monitor model missing-monitor", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(show.text).toContain("monitor not found");
			expect(show.changed).toBeUndefined();
			const set = await applyMonitorModelCommand("/monitor model missing-monitor cheap-fast", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(set.text).toContain("monitor not found");
			expect(ctx.registry.get(ctx.monitors[0]?.monitorId as string)?.model).toBeUndefined();
		});
	});

	test("an invalid selector is rejected with usage and leaves the model untouched", async () => {
		await withRegistry([{ name: "hourly-digest", model: "z-ai/glm-5.3" }], async (ctx) => {
			const outcome = await applyMonitorModelCommand("/monitor model hourly-digest @gajae_way_bot", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(outcome.changed).toBeUndefined();
			expect(outcome.text).toContain("a mention is not a model selection");
			expect(outcome.text).toContain("/monitor model");
			expect(ctx.registry.get(ctx.monitors[0]?.monitorId as string)?.model).toBe("z-ai/glm-5.3");
		});
	});

	test("non-model usage returns the command usage", async () => {
		await withRegistry([{ name: "hourly-digest" }], async (ctx) => {
			const outcome = await applyMonitorModelCommand("/monitor", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
			});
			expect(outcome.text).toContain("usage: `/monitor model");
			expect(outcome.changed).toBeUndefined();
		});
	});

	test("a profile named default is advertised as preset:default and still selectable", async () => {
		await withRegistry([{ name: "hourly-digest" }], async (ctx) => {
			await Bun.write(join(ctx.agentDir, "models.yml"), "profiles:\n  default: {}\n  cheap-fast: {}\n");
			const monitorId = ctx.monitors[0]?.monitorId as string;
			const shown = await applyMonitorModelCommand("/monitor model hourly-digest", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			const choices = shown.text.split("choices: ")[1]?.split(", ") ?? [];
			expect(choices).toContain("preset:default");
			expect(choices).not.toContain("default");

			const selected = await applyMonitorModelCommand("/monitor model hourly-digest preset:default", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			expect(selected.changed?.model).toEqual({ preset: "default" });
			expect(ctx.registry.get(monitorId)?.model).toEqual({ preset: "default" });

			const cleared = await applyMonitorModelCommand("/monitor model hourly-digest default", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
			});
			expect(cleared.changed?.model).toBeUndefined();
			expect(ctx.registry.get(monitorId)?.model).toBeUndefined();
		});
	});

	test("selector-looking profile names are escaped so every advertised choice round-trips", async () => {
		await withRegistry([{ name: "hourly-digest" }], async (ctx) => {
			await Bun.write(
				join(ctx.agentDir, "models.yml"),
				"profiles:\n  'x/y': {}\n  'model:x': {}\n  'default': {}\n  'preset:z': {}\n  'cheap-fast': {}\n",
			);
			const monitorId = ctx.monitors[0]?.monitorId as string;
			const shown = await applyMonitorModelCommand("/monitor model hourly-digest", {
				registry: ctx.registry,
				agentDir: ctx.agentDir,
				configModel: { preset: "base" },
				providerModels: ["z-ai/glm-5.3"],
			});
			const choices = shown.text.split("choices: ")[1]?.split(", ") ?? [];
			expect(choices).toContain("preset:x/y");
			expect(choices).toContain("preset:model:x");
			expect(choices).toContain("preset:default");
			expect(choices).toContain("preset:preset:z");
			expect(choices).toContain("cheap-fast");
			expect(choices).not.toContain("x/y");
			expect(choices).not.toContain("model:x");
			expect(choices).not.toContain("default");
			expect(choices).not.toContain("preset:z");

			for (const [label, expected] of [
				["preset:x/y", "x/y"],
				["preset:model:x", "model:x"],
				["preset:default", "default"],
				["preset:preset:z", "preset:z"],
				["cheap-fast", "cheap-fast"],
			] as const) {
				const selected = await applyMonitorModelCommand(`/monitor model hourly-digest ${label}`, {
					registry: ctx.registry,
					agentDir: ctx.agentDir,
					configModel: { preset: "base" },
				});
				expect(selected.changed?.model).toEqual({ preset: expected });
				expect(ctx.registry.get(monitorId)?.model).toEqual({ preset: expected });
			}
		});
	});

	test("a receipt persistence failure rolls back the model update atomically", async () => {
		await withRegistry([{ name: "hourly-digest", model: "z-ai/glm-5.3" }], async (ctx) => {
			const monitorId = ctx.monitors[0]?.monitorId as string;
			await expect(
				applyMonitorModelCommand("/monitor model hourly-digest cheap-fast", {
					registry: ctx.registry,
					agentDir: ctx.agentDir,
					persistReceipt: () => {
						throw new Error("receipt store failed");
					},
				}),
			).rejects.toThrow("receipt store failed");
			expect(ctx.registry.get(monitorId)?.model).toBe("z-ai/glm-5.3");
		});
	});
});

async function connect(
	socketPath: string,
): Promise<{ send(value: unknown): void; close(): void; frames: Array<Record<string, unknown>> }> {
	const frames: Array<Record<string, unknown>> = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, chunk) {
				buffered += chunk.toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line.trim()) frames.push(JSON.parse(line));
			},
		},
	});
	return { send: (value) => socket.write(`${JSON.stringify(value)}\n`), close: () => socket.end(), frames };
}

async function waitFor(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 400; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

async function withMonitorGateway<T>(
	body: (context: {
		client: Awaited<ReturnType<typeof connect>>;
		database: Store;
		monitors: MonitorRecord[];
		port: ScriptedSessionPort;
		request: (id: string, verb: string, params?: unknown) => Promise<Record<string, unknown>>;
		replyText: (id: string) => Promise<string>;
		seedSession: (key: string, sessionId: string, epoch?: number) => void;
	}) => Promise<T>,
	options: {
		readonly model?: GatewayConfig["model"] | null;
		readonly ownerTarget?: GatewayConfig["ownerTarget"];
		readonly channels?: GatewayConfig["channels"];
		readonly listProviderModels?: () => Promise<readonly string[]>;
	} = {},
): Promise<T> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-command-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		...(options.model === null ? {} : { model: options.model ?? { preset: "base" } }),
		ownerTarget: options.ownerTarget ?? { origin: OWNER_DM },
		channels: options.channels ?? { "slack:C1": { engagement: "mention-open" } },
	};
	await Bun.write(join(config.gjc.agentDir, "models.yml"), "profiles:\n  cheap-fast: {}\n");
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, config.gjc.agentDir);
	const authority = { canonicalAgentDir: config.gjc.agentDir, identity: `gjc:${config.gjc.agentDir}` };
	const seedSession = (key: string, sessionId: string, epoch = 0): void => {
		database.transaction((tx) => {
			const recorded = database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey: key,
				epoch,
				repo: join(home, "workspace"),
			});
			if (!recorded) throw new Error("session seed lost to an epoch change");
		});
	};
	const registry = new MonitorRegistry(database);
	const monitors = [
		registry.add({
			name: "hourly-digest",
			trigger: { kind: "cron", schedule: "0 9 * * *" },
			eventTypes: ["digest.hourly"],
			enabled: false,
		}),
	];
	monitors.push(
		registry.add({
			name: "dup",
			trigger: { kind: "cron", schedule: "0 10 * * *" },
			eventTypes: ["dup.one"],
			enabled: false,
		}),
		registry.add({
			name: "dup",
			trigger: { kind: "cron", schedule: "0 11 * * *" },
			eventTypes: ["dup.two"],
			enabled: false,
		}),
	);
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			onStop: () => database.close(),
			...(options.listProviderModels ? { listProviderModels: options.listProviderModels } : {}),
		});
		client = await connect(config.socketPath);
		const connected = client;
		connected.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await Bun.sleep(5);
		const request = async (id: string, verb: string, params?: unknown) => {
			connected.send({ v: "0.1", type: "request", id, verb, ...(params === undefined ? {} : { params }) });
			await waitFor(
				() => connected.frames.some((frame) => frame.id === id && frame.type !== "event"),
				`${verb} ${id} did not answer`,
			);
			return connected.frames.find((frame) => frame.id === id && frame.type !== "event") as Record<string, unknown>;
		};
		let repliesSeen = 0;
		const replyText = async (id: string) => {
			await waitFor(
				() =>
					connected.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message").length >
					repliesSeen,
				`chat.message ${id} did not arrive`,
			);
			const frames = connected.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
			repliesSeen = frames.length;
			const frame = frames.at(-1) as { payload?: { text?: string } } | undefined;
			return String(frame?.payload?.text ?? "");
		};
		return await body({ client: connected, database, monitors, port, request, replyText, seedSession });
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
}

const SLACK_ORIGIN = { platform: "slack", kind: "channel", conversationId: "C1" } as const;
const as = (authorId: string) => ({ mentioned: true, group: true, authorId });
let freshSlackSequence = 0;
const freshSlackMessageId = (channel = "C1") =>
	`${channel}:${Math.floor(Date.now() / 1000)}.${String(++freshSlackSequence).padStart(6, "0")}`;

test("/monitor model over chat.send shows, updates and clears a monitor's model for the owner", async () => {
	await withMonitorGateway(async ({ request, replyText, database, monitors }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		expect(
			await request("show", "chat.send", {
				origin: OWNER_DM,
				text: `/monitor model ${target.name}`,
				engagement: as(OWNER_ID),
			}),
		).toMatchObject({ type: "response", result: { engaged: true } });
		const shown = await replyText("show");
		expect(shown).toContain("default model");
		expect(shown).toContain("cheap-fast");
		expect(shown).toContain("base");

		expect(
			await request("show-shared", "chat.send", {
				origin: SLACK_ORIGIN,
				text: `/monitor model ${target.name}`,
				engagement: as(OWNER_ID),
			}),
		).toMatchObject({ type: "response", result: { engaged: true } });
		const sharedShown = await replyText("show-shared");
		expect(sharedShown).toContain("default model");
		expect(sharedShown).not.toContain("cheap-fast");
		expect(sharedShown).not.toContain("base");

		expect(
			await request("set", "chat.send", {
				origin: SLACK_ORIGIN,
				text: `/monitor model ${target.name} cheap-fast`,
				engagement: as(OWNER_ID),
			}),
		).toMatchObject({ type: "response", result: { engaged: true } });
		expect(await replyText("set")).toContain("default model → preset cheap-fast");
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toEqual({ preset: "cheap-fast" });

		expect(
			await request("clear", "chat.send", {
				origin: SLACK_ORIGIN,
				text: `/monitor model ${target.monitorId} default`,
				engagement: as(OWNER_ID),
			}),
		).toMatchObject({ type: "response", result: { engaged: true } });
		expect(await replyText("clear")).toContain("preset cheap-fast → default model");
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
	});
});

test("clearing a monitor override without a gateway default recreates its bound session before replying", async () => {
	await withMonitorGateway(
		async ({ request, replyText, database, monitors, seedSession }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const registry = new MonitorRegistry(database);
			registry.update({ monitorId: target.monitorId, model: { preset: "cheap-fast" } });
			const key = originKey(monitorSessionOrigin(target.monitorId, "digest.hourly"));
			seedSession(key, "old-session");
			expect(database.bindings.getSessionRecord(key)).toMatchObject({ sessionId: "old-session", epoch: 0 });

			expect(
				await request("clear", "chat.send", {
					origin: SLACK_ORIGIN,
					text: `/monitor model ${target.name} default`,
					engagement: as(OWNER_ID),
				}),
			).toMatchObject({ type: "response", result: { engaged: true } });
			expect(await replyText("clear")).toContain("preset cheap-fast → default model");
			expect(database.bindings.getSessionRecord(key)).toMatchObject({ sessionId: "", epoch: 1 });
			expect(registry.get(target.monitorId)?.model).toBeUndefined();
			expect(database.core.metaGet(monitorPendingSessionResetKey(target.monitorId))).toBeUndefined();
		},
		{ model: null },
	);
});

test("clearing an override equal to the gateway default leaves its bound session intact", async () => {
	await withMonitorGateway(async ({ request, replyText, database, monitors, seedSession }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		const registry = new MonitorRegistry(database);
		registry.update({ monitorId: target.monitorId, model: { preset: "base" } });
		const key = originKey(monitorSessionOrigin(target.monitorId, "digest.hourly"));
		seedSession(key, "old-session");

		expect(
			await request("clear", "chat.send", {
				origin: SLACK_ORIGIN,
				text: `/monitor model ${target.name} default`,
				engagement: as(OWNER_ID),
			}),
		).toMatchObject({ type: "response", result: { engaged: true } });
		await replyText("clear");
		expect(database.bindings.getSessionRecord(key)).toMatchObject({ sessionId: "old-session", epoch: 0 });
	});
});

test("a base-version Slack message already persisted as chat is not applied as a fresh /monitor mutation", async () => {
	await withMonitorGateway(async ({ request, database, monitors }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		const legacyOrigin = {
			platform: "slack",
			kind: "thread",
			conversationId: "C1:900.0",
			parentId: "C1",
		} as const;
		database.transaction((tx) => {
			expect(
				database.inbox.enqueue(tx, {
					messageId: "C1:900.0",
					originKey: originKey(legacyOrigin),
					originRefJson: JSON.stringify(legacyOrigin),
					body: "<@UBOT> /monitor model hourly-digest cheap-fast",
					engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: OWNER_ID }),
				}),
			).toBe(true);
		});
		const response = await request("legacy", "chat.send", {
			origin: SLACK_ORIGIN,
			messageId: "C1:900.0",
			text: `/monitor model ${target.name} cheap-fast`,
			engagement: as(OWNER_ID),
		});
		expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: true } });
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
		expect(database.outbox.list().filter((row) => row.originKey === "slack/channel/C1")).toHaveLength(0);
	});
});

test("a pruned base-version Slack /monitor row is still not replayed as a monitor mutation", async () => {
	await withMonitorGateway(async ({ request, database, monitors }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		const messageId = "C1:901.0";
		const legacyOrigin = {
			platform: "slack",
			kind: "thread",
			conversationId: messageId,
			parentId: "C1",
		} as const;
		const legacyKey = originKey(legacyOrigin);
		database.transaction((tx) => {
			expect(
				database.inbox.enqueue(tx, {
					messageId,
					originKey: legacyKey,
					originRefJson: JSON.stringify(legacyOrigin),
					body: "<@UBOT> /monitor model hourly-digest cheap-fast",
					engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: OWNER_ID }),
				}),
			).toBe(true);
			database.inbox.discardBefore(tx, legacyKey, "2100-01-01T00:00:00.000Z");
			expect(database.inbox.sweep(tx, { historyCutoff: "2100-01-01T00:00:00.000Z", batch: 10 }).deleted).toBe(1);
		});
		expect(database.inbox.messageExists(messageId)).toBe(false);
		const response = await request("legacy-pruned", "chat.send", {
			origin: SLACK_ORIGIN,
			messageId,
			text: `/monitor model ${target.name} cheap-fast`,
			engagement: as(OWNER_ID),
		});
		expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: true } });
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
		expect(database.outbox.list().filter((row) => row.originKey === "slack/channel/C1")).toHaveLength(0);
	});
});

test("a base-swept Slack message with no durable marker is not replayed as a monitor mutation", async () => {
	await withMonitorGateway(async ({ request, database, monitors }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		const messageId = "C1:902.0";
		const legacyOrigin = {
			platform: "slack",
			kind: "thread",
			conversationId: messageId,
			parentId: "C1",
		} as const;
		const legacyKey = originKey(legacyOrigin);
		database.transaction((tx) => {
			expect(
				database.inbox.enqueue(tx, {
					messageId,
					originKey: legacyKey,
					originRefJson: JSON.stringify(legacyOrigin),
					body: "<@UBOT> /monitor model hourly-digest cheap-fast",
					engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: OWNER_ID }),
				}),
			).toBe(true);
			database.inbox.discardBefore(tx, legacyKey, "2100-01-01T00:00:00.000Z");
			expect(database.inbox.sweep(tx, { historyCutoff: "2100-01-01T00:00:00.000Z", batch: 10 }).deleted).toBe(1);
		});
		// The base-version sweep deleted completed Slack rows without writing a marker.
		database.core.metaDelete(`slack-swept:${messageId}`);
		expect(database.inbox.messageExists(messageId)).toBe(false);
		expect(database.inbox.slackSweptOrigin(messageId)).toBeUndefined();
		const response = await request("base-swept-slack", "chat.send", {
			origin: legacyOrigin,
			messageId,
			text: `/monitor model ${target.name} cheap-fast`,
			engagement: as(OWNER_ID),
		});
		expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: true } });
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
		expect(database.outbox.list()).toHaveLength(0);
	});
});

const DISCORD_OWNER_ID = "100000000000000001";
const DISCORD_OWNER = {
	origin: { platform: "discord", kind: "dm", conversationId: "d-owner", peerId: DISCORD_OWNER_ID },
} as const;
const DISCORD_CHANNEL = { platform: "discord", kind: "channel", conversationId: "C-DISCORD" } as const;
const DISCORD_CHANNELS = {
	"slack:C1": { engagement: "mention-open" as const },
	"discord:C-DISCORD": { engagement: "mention-open" as const },
};
const discordEngagement = { mentioned: true, group: true, authorId: DISCORD_OWNER_ID };

test("a pruned base-version Discord /monitor row is not replayed as a monitor mutation", async () => {
	await withMonitorGateway(
		async ({ request, database, monitors }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const messageId = "100000000000000101";
			const legacyOrigin = {
				platform: "discord",
				kind: "dm",
				conversationId: "d-owner",
				peerId: DISCORD_OWNER_ID,
			} as const;
			const legacyKey = originKey(legacyOrigin);
			database.transaction((tx) => {
				expect(
					database.inbox.enqueue(tx, {
						messageId,
						originKey: legacyKey,
						originRefJson: JSON.stringify(legacyOrigin),
						body: `/monitor model ${target.name} cheap-fast`,
						engagementJson: JSON.stringify(discordEngagement),
					}),
				).toBe(true);
				database.inbox.discardBefore(tx, legacyKey, "2100-01-01T00:00:00.000Z");
				expect(database.inbox.sweep(tx, { historyCutoff: "2100-01-01T00:00:00.000Z", batch: 10 }).deleted).toBe(1);
			});
			expect(database.inbox.messageExists(messageId)).toBe(false);
			expect(database.inbox.discordSweptOrigin(messageId)).toBe(legacyKey);
			const response = await request("discord-legacy-pruned", "chat.send", {
				origin: legacyOrigin,
				messageId,
				text: `/monitor model ${target.name} cheap-fast`,
				engagement: discordEngagement,
			});
			expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: true } });
			expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
			expect(database.outbox.list().filter((row) => row.originKey === legacyKey)).toHaveLength(0);
		},
		{ ownerTarget: DISCORD_OWNER, channels: DISCORD_CHANNELS },
	);
});

test("a pruned Discord thread-starter /monitor row is not replayed in its parent channel", async () => {
	await withMonitorGateway(
		async ({ request, database, monitors }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const messageId = "100000000000000201";
			const legacyOrigin = {
				platform: "discord",
				kind: "thread",
				conversationId: messageId,
				parentId: DISCORD_CHANNEL.conversationId,
				threadVisibility: "public",
			} as const;
			const legacyKey = originKey(legacyOrigin);
			database.transaction((tx) => {
				expect(
					database.inbox.enqueue(tx, {
						messageId,
						originKey: legacyKey,
						originRefJson: JSON.stringify(legacyOrigin),
						body: `/monitor model ${target.name} cheap-fast`,
						engagementJson: JSON.stringify(discordEngagement),
					}),
				).toBe(true);
				database.inbox.discardBefore(tx, legacyKey, "2100-01-01T00:00:00.000Z");
				expect(database.inbox.sweep(tx, { historyCutoff: "2100-01-01T00:00:00.000Z", batch: 10 }).deleted).toBe(1);
			});
			expect(database.inbox.messageExists(messageId)).toBe(false);
			expect(database.inbox.discordSweptOrigin(messageId)).toBe(legacyKey);
			expect(database.inbox.discordSweptStarterParent(messageId)).toBe(DISCORD_CHANNEL.conversationId);
			const response = await request("discord-thread-starter-pruned", "chat.send", {
				origin: DISCORD_CHANNEL,
				messageId,
				text: `/monitor model ${target.name} cheap-fast`,
				engagement: discordEngagement,
			});
			expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: true } });
			expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
			expect(database.outbox.list().filter((row) => row.originKey === originKey(DISCORD_CHANNEL))).toHaveLength(0);
		},
		{ ownerTarget: DISCORD_OWNER, channels: DISCORD_CHANNELS },
	);
});

test("a pruned Discord /monitor identity from another origin is rejected", async () => {
	await withMonitorGateway(
		async ({ request, database, monitors }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const messageId = "100000000000000301";
			const legacyOrigin = {
				platform: "discord",
				kind: "channel",
				conversationId: "C-OTHER",
			} as const;
			const legacyKey = originKey(legacyOrigin);
			database.transaction((tx) => {
				expect(
					database.inbox.enqueue(tx, {
						messageId,
						originKey: legacyKey,
						originRefJson: JSON.stringify(legacyOrigin),
						body: `/monitor model ${target.name} cheap-fast`,
						engagementJson: JSON.stringify(discordEngagement),
					}),
				).toBe(true);
				database.inbox.discardBefore(tx, legacyKey, "2100-01-01T00:00:00.000Z");
				expect(database.inbox.sweep(tx, { historyCutoff: "2100-01-01T00:00:00.000Z", batch: 10 }).deleted).toBe(1);
			});
			const response = await request("discord-other-origin", "chat.send", {
				origin: DISCORD_CHANNEL,
				messageId,
				text: `/monitor model ${target.name} cheap-fast`,
				engagement: discordEngagement,
			});
			expect(response).toMatchObject({ type: "error", error: { code: "invalid_params" } });
			expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
		},
		{ ownerTarget: DISCORD_OWNER, channels: DISCORD_CHANNELS },
	);
});

test("clearing a model rotates persisted session origins for removed event types", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-reset-removed-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		await Bun.write(join(agentDir, "models.yml"), "profiles:\n  cheap-fast: {}\n");
		const workspace = join(home, "workspace");
		const port = new ScriptedSessionPort();
		attachTestBrokerOwnership(database, port, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "digest",
			trigger: { kind: "cron", schedule: "0 9 * * *" },
			eventTypes: ["digest.one", "digest.retired"],
			enabled: true,
		});
		const authority = { canonicalAgentDir: agentDir, identity: `gjc:${agentDir}` };
		const keptKey = originKey(monitorSessionOrigin(monitor.monitorId, "digest.one"));
		const retiredKey = originKey(monitorSessionOrigin(monitor.monitorId, "digest.retired"));
		for (const [key, sessionId] of [
			[keptKey, "old-kept"],
			[retiredKey, "old-retired"],
		] as const) {
			database.transaction((tx) => {
				const recorded = database?.bindings.recordOwnedBinding(tx, {
					authority,
					sessionId,
					originKey: key,
					epoch: 0,
					repo: workspace,
				});
				if (!recorded) throw new Error("session seed lost to an epoch change");
			});
		}
		registry.update({
			monitorId: monitor.monitorId,
			eventTypes: ["digest.one"],
			model: { preset: "cheap-fast" },
		});
		const memory = { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} };
		propagator = new MonitorPropagator({
			database: database as Store,
			registry,
			sessionPort: port,
			memory: memory as never,
			delivery: new DeliveryService(database as Store),
			emit: () => {},
			repo: workspace,
		});
		const outcome = await applyMonitorModelCommand(`/monitor model ${monitor.name} default`, {
			registry,
			agentDir,
		});
		expect(outcome.recreateSessions?.monitorId).toBe(monitor.monitorId);
		expect(database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId))).toBe("true");
		await propagator.recreateMonitorSessions(monitor.monitorId, "model_default_changed", { requirePending: true });
		for (const key of [keptKey, retiredKey])
			expect(database.bindings.getSessionRecord(key)).toMatchObject({ sessionId: "", epoch: 1 });
		expect(database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId))).toBeUndefined();
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a bulk model reset drains every retired host across further bounded sweep passes", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-reset-bulk-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		await Bun.write(join(agentDir, "models.yml"), "profiles:\n  cheap-fast: {}\n");
		const workspace = join(home, "workspace");
		const port = new ScriptedSessionPort();
		attachTestBrokerOwnership(database, port, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "digest",
			trigger: { kind: "cron", schedule: "0 9 * * *" },
			eventTypes: ["digest.one", "digest.two", "digest.three", "digest.retired"],
			enabled: true,
		});
		const authority = { canonicalAgentDir: agentDir, identity: `gjc:${agentDir}` };
		const seeded = ["digest.one", "digest.two", "digest.three", "digest.retired"].map((eventType, index) => {
			const key = originKey(monitorSessionOrigin(monitor.monitorId, eventType));
			const sessionId = `old-session-${index}`;
			database?.transaction((tx) => {
				const recorded = database?.bindings.recordOwnedBinding(tx, {
					authority,
					sessionId,
					originKey: key,
					epoch: 0,
					repo: workspace,
				});
				if (!recorded) throw new Error("session seed lost to an epoch change");
			});
			port.setSessionState(sessionId, { live: true, repo: workspace });
			return { key, sessionId };
		});
		registry.update({ monitorId: monitor.monitorId, model: { preset: "cheap-fast" } });
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: port,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: workspace,
		});
		const outcome = await applyMonitorModelCommand(`/monitor model ${monitor.name} default`, {
			registry,
			agentDir,
		});
		expect(outcome.recreateSessions?.monitorId).toBe(monitor.monitorId);
		await propagator.recreateMonitorSessions(monitor.monitorId, "model_default_changed", { requirePending: true });
		await propagator.retiredSessionSweepSettled();
		expect(port.closes.map(({ sessionId }) => sessionId).sort()).toEqual(
			seeded.map(({ sessionId }) => sessionId).sort(),
		);
		expect(database.core.metaKeysInRange("monitor_retired_session:", "monitor_retired_session;")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a bulk model reset schedules cleanup passes when a retired-session sweep is already active", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-reset-active-sweep-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		const workspace = join(home, "workspace");
		const port = new ScriptedSessionPort();
		attachTestBrokerOwnership(database, port, agentDir);
		const registry = new MonitorRegistry(database);
		const first = registry.add({
			name: "first",
			trigger: { kind: "cron", schedule: "0 9 * * *" },
			eventTypes: ["first.one"],
			enabled: true,
		});
		const second = registry.add({
			name: "second",
			trigger: { kind: "cron", schedule: "0 10 * * *" },
			eventTypes: ["second.one", "second.two", "second.three"],
			enabled: true,
		});
		const authority = { canonicalAgentDir: agentDir, identity: `gjc:${agentDir}` };
		const seed = (monitorId: string, eventTypes: readonly string[], prefix: string) =>
			eventTypes.map((eventType, index) => {
				const key = originKey(monitorSessionOrigin(monitorId, eventType));
				const sessionId = `${prefix}-${index}`;
				database?.transaction((tx) => {
					const recorded = database?.bindings.recordOwnedBinding(tx, {
						authority,
						sessionId,
						originKey: key,
						epoch: 0,
						repo: workspace,
					});
					if (!recorded) throw new Error("session seed lost to an epoch change");
				});
				port.setSessionState(sessionId, { live: true, repo: workspace });
				return sessionId;
			});
		const seeded = [
			...seed(first.monitorId, ["first.one"], "old-first"),
			...seed(second.monitorId, ["second.one", "second.two", "second.three"], "old-second"),
		];
		const turnRunning = port.turnRunning.bind(port);
		const entered = Promise.withResolvers<void>();
		const release = Promise.withResolvers<void>();
		port.turnRunning = async (input) => {
			if (input.sessionId === "old-first-0") {
				entered.resolve();
				await release.promise;
			}
			return await turnRunning(input);
		};
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: port,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: workspace,
		});
		await propagator.recreateMonitorSessions(first.monitorId, "model_default_changed");
		await entered.promise;
		await propagator.recreateMonitorSessions(second.monitorId, "model_default_changed");
		release.resolve();
		await propagator.retiredSessionSweepSettled();
		expect(port.closes.map(({ sessionId }) => sessionId).sort()).toEqual(seeded.sort());
		expect(database.core.metaKeysInRange("monitor_retired_session:", "monitor_retired_session;")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("an interrupted model clear recovers every bound session origin before monitor dispatch", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-model-reset-recovery-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	let restarted: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		await Bun.write(join(agentDir, "models.yml"), "profiles:\n  cheap-fast: {}\n");
		const workspace = join(home, "workspace");
		const port = new ScriptedSessionPort({
			onBind: (input) => `session-${input.originKey}-${input.epoch}`,
			onSend: async (input, scripted) => {
				const events = JSON.parse(input.text.match(/\[.*\]$/s)?.[0] ?? "[]") as Array<{ eventId: string }>;
				scripted.complete(
					input.opRef,
					JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: true }))),
				);
			},
		});
		attachTestBrokerOwnership(database, port, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "digest",
			trigger: { kind: "cron", schedule: "0 9 * * *" },
			eventTypes: ["digest.one", "digest.two"],
			enabled: true,
			burstPolicy: "serialize",
		});
		const authority = { canonicalAgentDir: agentDir, identity: `gjc:${agentDir}` };
		const firstKey = originKey(monitorSessionOrigin(monitor.monitorId, "digest.one"));
		const secondKey = originKey(monitorSessionOrigin(monitor.monitorId, "digest.two"));
		for (const [key, sessionId] of [
			[firstKey, "old-session-one"],
			[secondKey, "old-session-two"],
		] as const) {
			database.transaction((tx) => {
				const recorded = database?.bindings.recordOwnedBinding(tx, {
					authority,
					sessionId,
					originKey: key,
					epoch: 0,
					repo: workspace,
				});
				if (!recorded) throw new Error("session seed lost to an epoch change");
			});
		}
		registry.update({ monitorId: monitor.monitorId, model: { preset: "cheap-fast" } });
		const memory = { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} };
		const makePropagator = () =>
			new MonitorPropagator({
				database: database as Store,
				registry,
				sessionPort: port,
				memory: memory as never,
				delivery: new DeliveryService(database as Store),
				emit: () => {},
				repo: workspace,
			});
		propagator = makePropagator();
		const outcome = await applyMonitorModelCommand(`/monitor model ${monitor.name} default`, {
			registry,
			agentDir,
		});
		expect(outcome.recreateSessions?.monitorId).toBe(monitor.monitorId);
		expect(database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId))).toBe("true");

		// Simulate a crash after rotating the first origin: the reset intent must survive.
		const originalRunExclusive = port.runExclusive.bind(port);
		let interrupted = false;
		port.runExclusive = async (key, work) => {
			if (key === secondKey && !interrupted) {
				interrupted = true;
				throw new Error("simulated interruption");
			}
			return originalRunExclusive(key, work);
		};
		await expect(propagator.recreateMonitorSessions(monitor.monitorId, "model_default_changed")).rejects.toThrow(
			"simulated interruption",
		);
		expect(database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId))).toBe("true");
		expect(database.bindings.getSessionRecord(firstKey)).toMatchObject({ sessionId: "", epoch: 1 });
		expect(database.bindings.getSessionRecord(secondKey)).toMatchObject({ sessionId: "old-session-two", epoch: 0 });
		port.runExclusive = originalRunExclusive;

		// A fresh process recovers the pending reset before dispatching its event.
		restarted = makePropagator();
		await restarted.submitAwaitable(monitor.monitorId, "digest.two", { ok: true });
		expect(database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId))).toBeUndefined();
		expect(database.bindings.getSessionRecord(firstKey)).toMatchObject({ sessionId: "", epoch: 1 });
		expect(database.bindings.getSessionRecord(secondKey)).toMatchObject({
			sessionId: `session-${secondKey}-1`,
			epoch: 1,
		});
		expect(port.binds.at(-1)).toMatchObject({ originKey: secondKey, epoch: 1 });
		expect(port.binds.at(-1)?.model).toBeUndefined();
		expect(port.models).toHaveLength(0);
	} finally {
		await propagator?.drain();
		await restarted?.drain();
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a crash before the reply does not let a replayed model change overwrite a newer model", async () => {
	await withMonitorGateway(
		async ({ request, database, monitors, port, seedSession }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const registry = new MonitorRegistry(database);
			registry.update({ monitorId: target.monitorId, model: { preset: "cheap-fast" } });
			const key = originKey(monitorSessionOrigin(target.monitorId, "digest.hourly"));
			seedSession(key, "old-session");
			const originalRunExclusive = port.runExclusive.bind(port);
			port.runExclusive = async () => {
				throw new Error("simulated crash before reply");
			};
			const params = {
				origin: SLACK_ORIGIN,
				messageId: freshSlackMessageId(),
				text: `/monitor model ${target.name} default`,
				engagement: as(OWNER_ID),
			};
			await request("crash", "chat.send", params);
			port.runExclusive = originalRunExclusive;
			expect(registry.get(target.monitorId)?.model).toBeUndefined();

			registry.update({ monitorId: target.monitorId, model: "z-ai/glm-5.3" });
			const replay = await request("replay", "chat.send", params);
			expect(replay).toMatchObject({ type: "response", result: { engaged: true } });
			expect(registry.get(target.monitorId)?.model).toBe("z-ai/glm-5.3");
		},
		{ model: null },
	);
});

test("a replayed /monitor command reuses its persisted outcome and delivery identity", async () => {
	await withMonitorGateway(async ({ request, replyText, database, monitors, client }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		const messageId = freshSlackMessageId();
		const params = {
			origin: SLACK_ORIGIN,
			messageId,
			text: `/monitor model ${target.name} cheap-fast`,
			engagement: as(OWNER_ID),
		};
		const first = await request("first", "chat.send", params);
		const turnId = (first.result as { turnId?: string } | undefined)?.turnId;
		expect(typeof turnId).toBe("string");
		expect(await replyText("first")).toContain("default model → preset cheap-fast");
		const registry = new MonitorRegistry(database);
		expect(registry.get(target.monitorId)?.model).toEqual({ preset: "cheap-fast" });
		expect(database.outbox.list().filter((row) => row.originKey === "slack/channel/C1")).toHaveLength(1);

		registry.update({ monitorId: target.monitorId, model: "z-ai/glm-5.3" });
		const repliesBefore = client.frames.filter(
			(frame) => frame.type === "event" && frame.event === "chat.message",
		).length;
		const second = await request("second", "chat.send", params);
		expect(second).toMatchObject({ type: "response", result: { turnId, engaged: true } });
		expect(registry.get(target.monitorId)?.model).toBe("z-ai/glm-5.3");
		await Bun.sleep(20);
		expect(client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message").length).toBe(
			repliesBefore,
		);
		expect(database.outbox.list().filter((row) => row.originKey === "slack/channel/C1")).toHaveLength(1);
	});
});

test("concurrent duplicates of a /monitor update share one receipt after the catalog await", async () => {
	let release!: () => void;
	const catalogGate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let catalogCalls = 0;
	await withMonitorGateway(
		async ({ request, database, monitors, client }) => {
			const target = monitors[0];
			if (!target) throw new Error("missing fixture monitor");
			const messageId = freshSlackMessageId("D-owner");
			const params = {
				origin: OWNER_DM,
				messageId,
				text: `/monitor model ${target.name} cheap-fast`,
				engagement: as(OWNER_ID),
			};
			const first = request("first", "chat.send", params);
			const second = request("second", "chat.send", params);
			for (let attempt = 0; attempt < 200 && catalogCalls === 0; attempt++) await Bun.sleep(5);
			expect(catalogCalls).toBe(1);
			await Bun.sleep(20);
			release();
			const [firstResponse, secondResponse] = await Promise.all([first, second]);
			const firstResult = firstResponse.result as { turnId?: string } | undefined;
			const secondResult = secondResponse.result as { turnId?: string } | undefined;
			expect(firstResult?.turnId).toBeDefined();
			expect(secondResult?.turnId).toBe(firstResult?.turnId);
			expect(new MonitorRegistry(database).get(target.monitorId)?.model).toEqual({ preset: "cheap-fast" });
			const replies = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
			expect(replies).toHaveLength(1);
		},
		{
			listProviderModels: async () => {
				catalogCalls++;
				await catalogGate;
				return [];
			},
		},
	);
});

test("/monitor from an unauthorized user is refused and changes nothing", async () => {
	await withMonitorGateway(async ({ request, database, monitors }) => {
		const target = monitors[0];
		if (!target) throw new Error("missing fixture monitor");
		for (const [id, text] of [
			["member-show", `/monitor model ${target.name}`],
			["member-set", `/monitor model ${target.name} cheap-fast`],
			["member-default", `/monitor model ${target.name} default`],
		] as const) {
			const response = await request(id, "chat.send", {
				origin: SLACK_ORIGIN,
				text,
				engagement: as("U-MEMBER"),
			});
			expect(response).toMatchObject({ type: "response", result: { turnId: null, engaged: false } });
		}
		expect(new MonitorRegistry(database).get(target.monitorId)?.model).toBeUndefined();
	});
});

test("prompt images cannot be combined with /monitor", async () => {
	const validPng = Uint8Array.from(
		Buffer.from(
			"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
			"base64",
		),
	);
	const { images } = await preparePromptImages([validPng]);
	await withMonitorGateway(async ({ request }) => {
		await expect(
			request("image", "chat.send", {
				origin: SLACK_ORIGIN,
				text: "/monitor model hourly-digest cheap-fast",
				images,
				engagement: as(OWNER_ID),
			}),
		).resolves.toMatchObject({ type: "error", error: { code: "invalid_params" } });
	});
});
