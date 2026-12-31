import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatProgressActivity, ChatProgressPayload } from "@gajae-gateway/protocol";
import { DiscordAdapterStartupError, loadDiscordAdapterConfig } from "../src/config";
import {
	type DiscordClientLike,
	type GatewayClientLike,
	ReconnectingGateway,
	settleDiscordDelivery,
	subscribeDiscordProgress,
	WorkingStatus,
} from "../src/main";
import {
	ActivityStatusMessage,
	formatStatusElapsed,
	formatStatusMessage,
	renderStatusActivity,
	statusMessageAllowedForChannel,
} from "../src/status-message";

const ORIGIN = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;

async function eventually(check: () => boolean | Promise<boolean>, timeoutMs = 2_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await check()) return;
		await Bun.sleep(5);
	}
	if (!(await check())) throw new Error("condition was not met before timeout");
}

function progress(overrides: Partial<ChatProgressPayload> = {}): ChatProgressPayload {
	return {
		turnId: "turn-1",
		origin: ORIGIN,
		elapsedMs: 61_000,
		toolCalls: 1,
		outputTokens: 100,
		activity: { kind: "tool", label: "bash", detail: "Running tests" },
		statusMessageAllowed: true,
		...overrides,
	};
}

function harness(
	options: {
		deleteFailures?: number;
		sendFailure?: boolean;
		sendFailures?: number;
		history?: readonly unknown[];
		message?: { edit?: (payload: { content: string; allowedMentions?: unknown }) => Promise<unknown> };
	} = {},
) {
	const payloads: Array<{ content: string; allowedMentions?: unknown; nonce?: string; enforceNonce?: boolean }> = [];
	const sends: string[] = [];
	const edits: string[] = [];
	const editPayloads: Array<{ content: string; allowedMentions?: unknown }> = [];
	const deletions: string[] = [];
	const errors: string[] = [];
	let deleteFailures = options.deleteFailures ?? 0;
	let sendFailures = options.sendFailures ?? 0;
	const message = {
		id: "status-1",
		author: { id: "bot-1", bot: true },
		content: "",
		edit: async (payload: { content: string; allowedMentions?: unknown }) => {
			if (options.message?.edit) return await options.message.edit(payload);
			edits.push(payload.content);
			editPayloads.push(payload);
		},
		delete: async () => {
			if (deleteFailures > 0) {
				deleteFailures--;
				throw Object.assign(new Error("temporary delete failure"), { status: 500 });
			}
			deletions.push("status-1");
		},
	};
	const channel = {
		send: async (payload: { content: string; allowedMentions?: unknown; nonce?: string; enforceNonce?: boolean }) => {
			if (options.sendFailure || sendFailures > 0) {
				if (sendFailures > 0) sendFailures--;
				throw new Error("send denied");
			}
			payloads.push(payload);
			sends.push(payload.content);
			return message;
		},
		messages: {
			fetch: async (target: string | { limit?: number }) => {
				if (typeof target === "string") return target === "status-1" ? message : undefined;
				return options.history ?? [];
			},
			delete: async (id: string) => {
				if (deleteFailures > 0) {
					deleteFailures--;
					throw Object.assign(new Error("temporary orphan delete failure"), { status: 500 });
				}
				deletions.push(id);
			},
			edit: async (_id: string, payload: { content: string; allowedMentions?: unknown }) => {
				if (options.message?.edit) return await options.message.edit(payload);
				edits.push(payload.content);
				editPayloads.push(payload);
			},
		},
	};
	const discord: DiscordClientLike = {
		user: { id: "bot-1" },
		channels: { fetch: async () => channel },
	};
	const log = { error: (line: string) => void errors.push(line) };
	return { discord, channel, message, payloads, sends, edits, editPayloads, deletions, errors, log };
}

async function withTempHome<T>(fn: (home: string) => Promise<T>): Promise<T> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-status-message-"));
	try {
		return await fn(home);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}

async function loadConfigIn(
	home: string,
	config: unknown,
): Promise<Awaited<ReturnType<typeof loadDiscordAdapterConfig>>> {
	await writeFile(join(home, "token"), "secret-token");
	await writeFile(join(home, "adapter-discord.json"), JSON.stringify(config));
	return await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
}

test("statusMessage config is optional and off by default, with per-channel override and strict validation", async () => {
	await withTempHome(async (home) => {
		const omitted = await loadConfigIn(home, { tokenFile: "token" });
		expect(omitted.statusMessage).toBeUndefined();
		expect(omitted.channels).toBeUndefined();

		const loaded = await loadConfigIn(home, {
			tokenFile: "token",
			statusMessage: {
				enabled: true,
				delayMs: 120_000,
				editThrottleMs: 30_000,
				deleteRetries: 2,
				deleteRetryDelayMs: 2_500,
			},
			channels: {
				on: { engagement: "open", statusMessage: true },
				off: { engagement: "open", statusMessage: false },
			},
		});
		expect(loaded.statusMessage).toEqual({
			enabled: true,
			delayMs: 120_000,
			editThrottleMs: 30_000,
			deleteRetries: 2,
			deleteRetryDelayMs: 2_500,
		});
		expect(loaded.channels?.on?.statusMessage).toBe(true);
		expect(loaded.channels?.off?.statusMessage).toBe(false);

		const invalidConfigs: unknown[] = [
			{ statusMessage: true },
			{ statusMessage: { enabled: "yes" } },
			{ statusMessage: { delayMs: 0 } },
			{ statusMessage: { delayMs: 1.5 } },
			{ statusMessage: { editThrottleMs: -1 } },
			{ statusMessage: { deleteRetries: -1 } },
			{ statusMessage: { deleteRetryDelayMs: 0 } },
			{ statusMessage: { unknownField: true } },
			{ channels: { c: { statusMessage: "true" } } },
		];
		for (const invalid of invalidConfigs) {
			await writeFile(
				join(home, "adapter-discord.json"),
				JSON.stringify({ tokenFile: "token", ...(invalid as Record<string, unknown>) }),
			);
			await expect(loadDiscordAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toBeInstanceOf(
				DiscordAdapterStartupError,
			);
		}
	});
});

test("status message posts after the configured delay with activity and elapsed time", async () => {
	await withTempHome(async (home) => {
		const { discord, payloads, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 25, editThrottleMs: 10_000 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await Bun.sleep(10);
		expect(sends).toEqual([]);
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 1 min"]);
		expect(payloads[0]?.allowedMentions).toEqual({ parse: [] });
		await status.clear("channel-1");
	});
});

test("re-arming an ongoing turn preserves the visible status message", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, edits, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		// A follow-up or accepted edit steered into the same ongoing turn re-arms.
		status.arm("channel-1");
		await status.drain();
		expect(deletions).toEqual([]);
		expect(sends).toEqual(["bash · 1 min"]);
		await Bun.sleep(2);
		await status.update(
			progress({
				activity: { kind: "tool", label: "edit", detail: "Editing files" },
			}),
		);
		await eventually(() => edits.length === 1);
		expect(edits).toEqual(["edit · 1 min"]);
		expect(deletions).toEqual([]);
		await status.clear("channel-1");
	});
});

test("re-arming an ongoing turn does not restart the status delay", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1200, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await Bun.sleep(500);
		status.arm("channel-1");
		await status.update(progress());
		await status.drain();
		expect(deletions).toEqual([]);
		expect(sends).toEqual([]);
		// The original 1200ms delay expires ~700ms after the re-arm; a restarted
		// delay would not fire until ~1200ms after it.
		await eventually(() => sends.length === 1, 900);
		expect(sends).toEqual(["bash · 1 min"]);
		await status.clear("channel-1");
	});
});

test("re-arming retries a status message whose post failed", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, errors } = harness({ sendFailures: 1 });
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => errors.some((line) => line.includes("status message post failed")));
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 1 min"]);
		await status.clear("channel-1");
	});
});

test("re-arming after a never-progressed scheduled entry expires reschedules the delay", async () => {
	await withTempHome(async (home) => {
		const { discord, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 80, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1", undefined, null);
		await Bun.sleep(120);
		expect(sends).toEqual([]);
		status.arm("channel-1", undefined, null);
		await status.update(progress({ turnId: "turn-2", elapsedMs: 5_000 }));
		expect(sends).toEqual([]);
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 5s"]);
		await status.clear("channel-1");
	});
});

test("re-arming before progress resets a new turn using the progress elapsed clock", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 600, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1", undefined, "turn-1");
		// A fast/silent turn can end before its first progress frame or final.
		status.arm("channel-1", undefined, "turn-2");
		await status.update(
			progress({
				turnId: "turn-2",
				elapsedMs: 10_000,
				activity: { kind: "thinking", label: "Planning" },
			}),
		);
		// The fresh delay is anchored to turn-2's elapsed clock, so 10s exceeds
		// the 600ms delay and the status posts immediately rather than waiting.
		expect(sends).toEqual(["Planning · 10s"]);
		expect(deletions).toEqual([]);
		await status.clear("channel-1");
	});
});

test("progress from a new turn replaces an entry preserved across a missed final clear", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1", undefined, "turn-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		// No final frame arrived (for example across a reconnect): the old entry is
		// still present when the next turn is armed.
		status.arm("channel-1", undefined, "turn-2");
		await status.update(
			progress({
				turnId: "turn-2",
				elapsedMs: 5_000,
				activity: { kind: "thinking", label: "Planning" },
			}),
		);
		await eventually(() => sends.length === 2);
		await eventually(() => deletions.length === 1);
		expect(sends).toEqual(["bash · 1 min", "Planning · 5s"]);
		await status.clear("channel-1");
	});
});

test("new turn replacement keeps its status when the retired turn's deferred cleanup overlaps the send", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const sends: string[] = [];
		const edits: Array<{ readonly id: string; readonly content: string }> = [];
		const deletions: string[] = [];
		const errors: string[] = [];
		const history: Array<Record<string, unknown>> = [];
		let releaseOldDelete!: () => void;
		const oldDeleteGate = new Promise<void>((resolve) => {
			releaseOldDelete = resolve;
		});
		let oldDeleteStarted = false;
		let releaseNewSend!: () => void;
		const newSendGate = new Promise<void>((resolve) => {
			releaseNewSend = resolve;
		});
		let newSendStarted = false;
		const oldMessage = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			edit: async () => {},
			delete: async () => {
				oldDeleteStarted = true;
				await oldDeleteGate;
				deletions.push("status-1");
			},
		};
		const channel = {
			send: async (payload: { content: string; nonce?: string }) => {
				sends.push(payload.content);
				if (sends.length === 1) return oldMessage;
				newSendStarted = true;
				const message = {
					id: "status-2",
					author: { id: "bot-1", bot: true },
					content: payload.content,
					nonce: payload.nonce,
					createdTimestamp: Date.now(),
					edit: async (editPayload: { content: string }) =>
						void edits.push({ id: "status-2", content: editPayload.content }),
					delete: async () => void deletions.push("status-2"),
				};
				history.push(message);
				await newSendGate;
				return message;
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => {
					if (typeof target === "string") return target === "status-1" ? oldMessage : undefined;
					return history;
				},
				delete: async (id: string) => void deletions.push(id),
				edit: async (id: string, payload: { content: string }) => {
					if (id === "status-2") edits.push({ id, content: payload.content });
				},
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: { fetch: async () => channel },
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", pendingReconcileRetryMs: 60_000 },
		);
		status.arm("channel-1", undefined, "turn-1");
		await status.update(progress({ turnId: "turn-1", elapsedMs: 61_000 }));
		await eventually(() => sends.length === 1);
		await status.drain();
		expect(deletions).toEqual([]);

		const replacement = status.update(
			progress({
				turnId: "turn-2",
				elapsedMs: 5_000,
				activity: { kind: "thinking", label: "Planning" },
			}),
		);
		await eventually(() => oldDeleteStarted && newSendStarted);
		releaseOldDelete();
		try {
			await eventually(async () => {
				const stored = JSON.parse(await readFile(storePath, "utf8")) as {
					pending?: Record<string, unknown>;
					messages?: Record<string, { turnId?: string }>;
				};
				return stored.pending === undefined && stored.messages?.["status-2"]?.turnId === "turn-2";
			});
			// Deferred cleanup for turn-1 finished while turn-2's send response was
			// still pending; the accepted turn-2 message must still exist.
			expect(deletions).toEqual(["status-1"]);
			expect(errors).toEqual([]);
		} finally {
			releaseNewSend();
			await replacement;
			await status.drain();
		}
		expect(sends).toEqual(["bash · 1 min", "Planning · 5s"]);
		expect(deletions).toEqual(["status-1"]);
		const stored = JSON.parse(await readFile(storePath, "utf8")) as {
			messages?: Record<string, { turnId?: string }>;
		};
		expect(Object.keys(stored.messages ?? {})).toEqual(["status-2"]);
		expect(stored.messages?.["status-2"]?.turnId).toBe("turn-2");

		// The next heartbeat must edit the surviving message, not leave it missing.
		await status.update(
			progress({
				turnId: "turn-2",
				elapsedMs: 6_000,
				activity: { kind: "tool", label: "edit" },
			}),
		);
		await eventually(() => edits.some((entry) => entry.id === "status-2" && entry.content === "edit · 6s"));
		expect(deletions).toEqual(["status-1"]);
		await status.clear("channel-1");
		expect(deletions).toEqual(["status-1", "status-2"]);
	});
});

test("new turn replacement does not mark a live in-flight send for deletion when cleanup scan misses it", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const sends: string[] = [];
		const deletions: string[] = [];
		const errors: string[] = [];
		const history: Array<Record<string, unknown>> = [];
		let historyFetchCount = 0;
		let releaseOldDelete!: () => void;
		const oldDeleteGate = new Promise<void>((resolve) => {
			releaseOldDelete = resolve;
		});
		let oldDeleteStarted = false;
		let releaseNewSend!: () => void;
		const newSendGate = new Promise<void>((resolve) => {
			releaseNewSend = resolve;
		});
		let newSendStarted = false;
		let pendingNewMessage: Record<string, unknown> | undefined;
		const oldMessage = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			edit: async () => {},
			delete: async () => {
				oldDeleteStarted = true;
				await oldDeleteGate;
				deletions.push("status-1");
			},
		};
		const channel = {
			send: async (payload: { content: string; nonce?: string }) => {
				sends.push(payload.content);
				if (sends.length === 1) return oldMessage;
				newSendStarted = true;
				pendingNewMessage = {
					id: "status-2",
					author: { id: "bot-1", bot: true },
					content: payload.content,
					nonce: payload.nonce,
					createdTimestamp: Date.now(),
					edit: async () => {},
					delete: async () => void deletions.push("status-2"),
				};
				await newSendGate;
				return pendingNewMessage;
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => {
					if (typeof target === "string") return target === "status-1" ? oldMessage : undefined;
					historyFetchCount++;
					return history;
				},
				delete: async (id: string) => void deletions.push(id),
				edit: async () => {},
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: { fetch: async () => channel },
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 50 },
		);
		status.arm("channel-1", undefined, "turn-1");
		await status.update(progress({ turnId: "turn-1", elapsedMs: 61_000 }));
		await eventually(() => sends.length === 1);
		await status.drain();

		const replacement = status.update(
			progress({
				turnId: "turn-2",
				elapsedMs: 5_000,
				activity: { kind: "thinking", label: "Planning" },
			}),
		);
		await eventually(() => oldDeleteStarted && newSendStarted);
		releaseOldDelete();
		await eventually(() => historyFetchCount >= 1);
		// The retired turn's cleanup proved the in-flight turn-2 send absent and
		// scheduled a retry; expose the accepted message before that retry runs.
		history.push(pendingNewMessage as Record<string, unknown>);
		try {
			await eventually(() => historyFetchCount >= 2);
			await Bun.sleep(10);
			expect(deletions).toEqual(["status-1"]);
			expect(errors).toEqual([]);
		} finally {
			releaseNewSend();
			await replacement;
			await status.drain();
		}
		expect(deletions).toEqual(["status-1"]);
		const stored = JSON.parse(await readFile(storePath, "utf8")) as {
			pending?: Record<string, unknown>;
			messages?: Record<string, { turnId?: string }>;
		};
		expect(stored.pending).toBeUndefined();
		expect(stored.messages?.["status-2"]?.turnId).toBe("turn-2");
		await status.clear("channel-1");
		expect(deletions).toEqual(["status-1", "status-2"]);
	});
});

test("a genuine new turn after clear schedules a fresh status message", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		await status.update(progress({ final: true }));
		await eventually(() => deletions.length === 1);
		status.arm("channel-1");
		await status.update(progress({ turnId: "turn-2", elapsedMs: 5_000 }));
		await eventually(() => sends.length === 2);
		expect(sends).toEqual(["bash · 1 min", "bash · 5s"]);
		await status.clear("channel-1");
	});
});

test("status message fails closed until the first authoritative progress frame arrives", async () => {
	await withTempHome(async (home) => {
		const { discord, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 5, editThrottleMs: 100 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await Bun.sleep(20);
		expect(sends).toEqual([]);
		await status.update(progress());
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 1 min"]);
		await status.clear("channel-1");
	});
});

test("status message renders only the tool label and never intent or argument detail", async () => {
	expect(renderStatusActivity({ kind: "tool", label: "bash", detail: "Running tests" })).toBe("bash");
	expect(renderStatusActivity({ kind: "tool", label: "bash", detail: "cat /etc/secrets" })).toBe("bash");
	expect(renderStatusActivity({ kind: "tool", label: "bash", detail: "unclassified path" })).toBe("bash");
	// An older producer tagged model-written intent with detailSource=intent; the
	// status must ignore it because model intent can echo injected profile data.
	const legacyIntent = {
		kind: "tool",
		label: "bash",
		detail: "Email operator@example.com the deploy key",
		detailSource: "intent",
	} as ChatProgressActivity & { detailSource: "intent" };
	expect(renderStatusActivity(legacyIntent)).toBe("bash");
	expect(renderStatusActivity({ kind: "thinking", label: "thinking" })).toBe("thinking");
	expect(renderStatusActivity(undefined)).toBe("Working");
	expect(formatStatusElapsed(45_000)).toBe("45s");
	expect(formatStatusElapsed(4 * 60_000)).toBe("4 min");
	expect(formatStatusElapsed(65 * 60_000)).toBe("1h 5m");
	expect(formatStatusMessage({ kind: "tool", label: "read", detail: "/home/me/secret" }, 61_000)).toBe("read · 1 min");

	await withTempHome(async (home) => {
		const { discord, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 5, editThrottleMs: 10_000 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress({ activity: legacyIntent }));
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 1 min"]);
		await status.clear("channel-1");
	});
});

test("status message edits only on activity change, throttles edits, and never only for the clock", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, edits } = harness();
		let clock = 0;
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => clock,
			{ enabled: true, delayMs: 5, editThrottleMs: 25, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		expect(sends).toEqual(["bash · 1 min"]);

		// Same activity with later elapsed: no edit just to advance the clock.
		await status.update(progress({ elapsedMs: 125_000 }));
		expect(edits).toEqual([]);

		// Activity changed inside the throttle window: coalesced until the timer expires.
		await status.update(
			progress({
				elapsedMs: 130_000,
				activity: { kind: "tool", label: "edit", detail: "Fixing the bug" },
			}),
		);
		await status.update(
			progress({
				elapsedMs: 140_000,
				activity: { kind: "tool", label: "write", detail: "Deploying the fix" },
			}),
		);
		expect(edits).toEqual([]);
		await eventually(() => edits.length === 1);
		expect(edits).toEqual(["write · 2 min"]);

		// The clock moving alone still does not edit.
		await status.update(
			progress({
				elapsedMs: 200_000,
				activity: { kind: "tool", label: "write", detail: "Deploying the fix" },
			}),
		);
		expect(edits).toHaveLength(1);

		// After the throttle window, a real activity change edits immediately.
		clock += 25;
		await status.update(
			progress({
				elapsedMs: 250_000,
				activity: { kind: "thinking", label: "thinking" },
			}),
		);
		expect(edits).toEqual(["write · 2 min", "thinking · 4 min"]);
		await status.clear("channel-1");
	});
});

test("per-channel override enables or disables the status message and bot-admitted rooms stay clear", async () => {
	await withTempHome(async (home) => {
		const sendsByChannel = new Map<string, string[]>();
		const channelFor = (id: string) => {
			const sends: string[] = [];
			sendsByChannel.set(id, sends);
			return {
				send: async (payload: { content: string }) => {
					sends.push(payload.content);
					return {
						id: `msg-${id}`,
						edit: async () => {},
						delete: async () => {},
					};
				},
			};
		};
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => channelFor(id),
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: false, delayMs: 1, editThrottleMs: 100 },
			{
				overrideOn: { engagement: "open", audience: "human-only", statusMessage: true },
				overrideOff: { engagement: "open", audience: "human-only", statusMessage: false },
				botRoom: { engagement: "open", audience: "all", statusMessage: true },
				botOnly: { engagement: "open", audience: "bot-only" },
			},
			join(home, "status-messages.json"),
		);
		for (const id of ["overrideOn", "overrideOff", "botRoom", "botOnly"]) {
			status.arm(id);
			await status.update(
				progress({
					origin: { platform: "discord", kind: "channel", conversationId: id },
				}),
			);
		}
		await eventually(() => (sendsByChannel.get("overrideOn") ?? []).length === 1);
		await Bun.sleep(10);
		expect(sendsByChannel.get("overrideOn")).toHaveLength(1);
		expect(sendsByChannel.get("overrideOff") ?? []).toEqual([]);
		expect(sendsByChannel.get("botRoom") ?? []).toEqual([]);
		expect(sendsByChannel.get("botOnly") ?? []).toEqual([]);
		expect(statusMessageAllowedForChannel({ engagement: "open", audience: "all" })).toBe(false);
		expect(statusMessageAllowedForChannel({ engagement: "closed", audience: "all" })).toBe(true);
		expect(statusMessageAllowedForChannel({ audience: "all" })).toBe(true);
		expect(statusMessageAllowedForChannel({ audience: "bot-only" })).toBe(true);
		for (const id of ["overrideOn", "overrideOff", "botRoom", "botOnly"]) await status.clear(id);
	});
});

test("thread turns inherit parent channel policy for multi-bot safety and overrides", async () => {
	await withTempHome(async (home) => {
		const sendsByThread = new Map<string, string[]>();
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => {
					const sends: string[] = [];
					sendsByThread.set(id, sends);
					return {
						send: async (payload: { content: string }) => {
							sends.push(payload.content);
							return { id: `msg-${id}`, edit: async () => {}, delete: async () => {} };
						},
					};
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100 },
			{
				botParent: { engagement: "open", audience: "all" },
				quietParent: { engagement: "open", audience: "human-only", statusMessage: false },
				parentOn: { engagement: "open", audience: "human-only", statusMessage: true },
			},
			join(home, "status-messages.json"),
		);
		const threadProgress = (conversationId: string, parentId: string) =>
			progress({
				origin: { platform: "discord", kind: "thread", conversationId, parentId },
			});
		status.arm("thread-bot", "botParent");
		await status.update(threadProgress("thread-bot", "botParent"));
		status.arm("thread-quiet", "quietParent");
		await status.update(threadProgress("thread-quiet", "quietParent"));
		// Global enabled is true, but parent override false must win.
		await Bun.sleep(20);
		expect(sendsByThread.get("thread-bot") ?? []).toEqual([]);
		expect(sendsByThread.get("thread-quiet") ?? []).toEqual([]);

		// Global off, parent override true must enable the thread.
		const enabledFromParent = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: false, delayMs: 1, editThrottleMs: 100 },
			{ parentOn: { engagement: "open", audience: "human-only", statusMessage: true } },
			join(home, "status-messages-2.json"),
		);
		enabledFromParent.arm("thread-on", "parentOn");
		await enabledFromParent.update(threadProgress("thread-on", "parentOn"));
		await eventually(() => (sendsByThread.get("thread-on") ?? []).length === 1);
		expect(sendsByThread.get("thread-on")).toEqual(["bash · 1 min"]);
		for (const id of ["thread-bot", "thread-quiet", "thread-on"]) await status.clear(id);
		await enabledFromParent.clear("thread-on");
	});
});

test("gateway-authoritative statusMessageAllowed=false suppresses posting even with local config enabled", async () => {
	await withTempHome(async (home) => {
		const { discord, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress({ statusMessageAllowed: false }));
		await Bun.sleep(20);
		expect(sends).toEqual([]);
		await status.clear("channel-1");

		const posted = harness();
		const postedStatus = new ActivityStatusMessage(
			posted.discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages-2.json"),
		);
		postedStatus.arm("channel-1");
		await postedStatus.update(progress());
		await eventually(() => posted.sends.length === 1);
		await postedStatus.update(progress({ statusMessageAllowed: false }));
		await eventually(() => posted.deletions.length === 1);
	});
});

test("missing statusMessageAllowed (older gateway) fails closed and never posts", async () => {
	const withoutFlag = () => {
		const payload = progress();
		delete (payload as { statusMessageAllowed?: boolean }).statusMessageAllowed;
		return payload;
	};
	await withTempHome(async (home) => {
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(withoutFlag());
		await Bun.sleep(20);
		expect(h.sends).toEqual([]);
		await status.clear("channel-1");

		const posted = harness();
		const postedStatus = new ActivityStatusMessage(
			posted.discord,
			posted.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages-2.json"),
		);
		postedStatus.arm("channel-1");
		await postedStatus.update(progress());
		await eventually(() => posted.sends.length === 1);
		await postedStatus.update(withoutFlag());
		await eventually(() => posted.deletions.length === 1);
	});
});

test("failed send-identity persistence blocks posting before any Discord send", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-store-dir");
		await mkdir(storePath);
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => h.errors.some((line) => line.includes("post failed")));
		await status.drain();
		expect(h.sends).toEqual([]);
		expect(h.deletions).toEqual([]);
	});
});

test("failed id persistence deletes the just-sent status message immediately", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness();
		const originalSend = h.channel.send;
		h.channel.send = async (payload) => {
			const sent = await originalSend(payload);
			// Replace the store file with a directory after the pending identity
			// was durably written but before Discord's returned id is persisted.
			await rm(storePath);
			await mkdir(storePath);
			return sent;
		};
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => h.sends.length === 1);
		await status.drain();
		expect(h.deletions).toEqual(["status-1"]);
		expect(h.errors.some((line) => line.includes("rolled back"))).toBe(true);
	});
});

test("failed id persistence keeps the message for turn-end clear when immediate delete fails", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness({ deleteFailures: 1 });
		const originalSend = h.channel.send;
		h.channel.send = async (payload) => {
			const sent = await originalSend(payload);
			await rm(storePath);
			await mkdir(storePath);
			return sent;
		};
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => h.sends.length === 1);
		await status.drain();
		expect(h.deletions).toEqual([]);
		expect(h.errors.some((line) => line.includes("post cleanup failed"))).toBe(true);
		await status.clear("channel-1");
		expect(h.deletions).toEqual(["status-1"]);
	});
});

test("global enabled off still respects per-channel false", async () => {
	await withTempHome(async (home) => {
		const { discord, sends } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100 },
			{ "channel-1": { engagement: "open", audience: "human-only", statusMessage: false } },
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await Bun.sleep(15);
		expect(sends).toEqual([]);
	});
});

test("status message is deleted when the turn ends, including silent and failed turns", async () => {
	// Direct clear.
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		await status.clear("channel-1");
		expect(deletions).toEqual(["status-1"]);
	});

	// Silent turn: only a final progress frame arrives, no delivery.
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => sends.length === 1);
		await status.update(progress({ final: true }));
		await eventually(() => deletions.length === 1);
		expect(deletions).toEqual(["status-1"]);
	});

	// Failed turn: final delivery fails after posting, and WorkingStatus clears the status message.
	await withTempHome(async (home) => {
		let statusPosted = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			edit: async () => {},
			delete: async () => void deletions.push("status-1"),
		};
		const discord: DiscordClientLike = {
			channels: {
				fetch: async () => ({
					send: async (payload: { content?: string }) => {
						if (typeof payload.content === "string" && payload.content.includes(" · ")) {
							statusPosted = true;
							return message;
						}
						throw Object.assign(new Error("reply send failed"), { code: 50013 });
					},
				}),
			},
		};
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			join(home, "status-messages.json"),
		);
		status.arm("channel-1", "m-1", { group: true, mentioned: true });
		await status.update(progress());
		await eventually(() => statusPosted);
		const requests: Array<{ verb: string; params: unknown }> = [];
		const gateway: GatewayClientLike = {
			request: async <T>(verb: string, params?: unknown) => {
				requests.push({ verb, params });
				return {} as T;
			},
			onChatMessage: () => () => {},
		};
		await settleDiscordDelivery(
			gateway,
			discord,
			{
				turnId: "turn-1",
				origin: ORIGIN,
				role: "assistant",
				text: "reply",
				final: true,
				deliveryId: "delivery-1",
			},
			undefined,
			status,
		);
		await eventually(() => deletions.length === 1);
		expect(deletions).toEqual(["status-1"]);
		expect(requests[0]?.verb).toBe("delivery.fail");
	});
});

test("failed status message delete retries, logs, and keeps the durable record", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const recoverable = harness({ deleteFailures: 2 });
		const status = new ActivityStatusMessage(
			recoverable.discord,
			recoverable.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => recoverable.sends.length === 1);
		await status.drain();
		const storedAfterPost = JSON.parse(await readFile(storePath, "utf8")) as {
			messages: Record<string, unknown>;
		};
		expect(Object.keys(storedAfterPost.messages)).toEqual(["status-1"]);
		await status.clear("channel-1");
		expect(recoverable.deletions).toEqual(["status-1"]);
		expect(recoverable.errors).toEqual([]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });

		const failing = harness({ deleteFailures: 3 });
		const failingStatus = new ActivityStatusMessage(
			failing.discord,
			failing.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
		);
		failingStatus.arm("channel-1");
		await failingStatus.update(progress());
		await eventually(() => failing.sends.length === 1);
		await failingStatus.clear("channel-1");
		expect(failing.deletions).toEqual([]);
		expect(failing.errors.some((line) => line.includes("delete failed"))).toBe(true);
		const retained = JSON.parse(await readFile(storePath, "utf8")) as {
			messages: Record<string, { conversationId: string; channelId: string; turnId?: string }>;
		};
		expect(retained.messages["status-1"]).toEqual({
			conversationId: "channel-1",
			channelId: "channel-1",
			turnId: "turn-1",
		});
	});
});

test("adapter startup orphan cleanup deletes persisted messages, retries failures, and logs final failures", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {
					"orphan-1": { conversationId: "channel-1", channelId: "channel-1" },
				},
			}),
		);
		let failures = 1;
		const deleted: string[] = [];
		const errors: string[] = [];
		const discord: DiscordClientLike = {
			channels: {
				fetch: async () => ({
					send: async () => ({}),
					messages: {
						delete: async (id: string) => {
							if (failures > 0) {
								failures--;
								throw Object.assign(new Error("temporary"), { status: 500 });
							}
							deleted.push(id);
						},
					},
				}),
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
			{ orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 1, failed: 0 });
		expect(deleted).toEqual(["orphan-1"]);
		expect(errors).toEqual([]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });

		// A persistent failure stays persisted and is logged after retries.
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {
					"orphan-2": { conversationId: "channel-1", channelId: "channel-1" },
				},
			}),
		);
		const failingDiscord: DiscordClientLike = {
			channels: {
				fetch: async () => ({
					send: async () => ({}),
					messages: {
						delete: async () => {
							throw new Error("still broken");
						},
					},
				}),
			},
		};
		const failingErrors: string[] = [];
		const failingStatus = new ActivityStatusMessage(
			failingDiscord,
			{ error: (line: string) => void failingErrors.push(line) },
			Date.now,
			{ enabled: true, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
			{ orphanReconcileMs: 0 },
		);
		expect(await failingStatus.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		expect(failingErrors.some((line) => line.includes("orphan cleanup failed"))).toBe(true);
		const retained = JSON.parse(await readFile(storePath, "utf8")) as {
			messages: Record<string, unknown>;
		};
		expect(Object.keys(retained.messages)).toEqual(["orphan-2"]);
	});
});

test("subscribeDiscordProgress clears the status message on a silent final tick", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			join(home, "status-messages.json"),
		);
		let emit: ((payload: ChatProgressPayload) => void) | undefined;
		const gateway: GatewayClientLike = {
			request: async <T>() => ({}) as T,
			onChatMessage: () => () => {},
			onChatProgress: (handler) => {
				emit = handler;
				return () => {};
			},
		};
		subscribeDiscordProgress(gateway, status, { error: () => {} });
		status.arm("channel-1", "m-1", { group: true, mentioned: true });
		await status.update(progress());
		await eventually(() => sends.length === 1);
		emit?.(progress({ final: true }));
		await eventually(() => deletions.length === 1);
		expect(deletions).toEqual(["status-1"]);
	});
});

test("status message stays alive past the reaction stale timeout when statusReactions is off", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			join(home, "status-messages.json"),
			150,
		);
		status.arm("channel-1", "m-1", { group: true, mentioned: true });
		await status.update(progress());
		await eventually(() => sends.length === 1);
		for (let index = 0; index < 5; index++) {
			await Bun.sleep(40);
			await status.update(progress({ elapsedMs: 61_000 + index * 1_000 }));
		}
		// More than 150ms of stale window has elapsed, kept alive by progress ticks.
		expect(deletions).toEqual([]);
		await status.update(progress({ final: true }));
		await eventually(() => deletions.length === 1);
	});
});

test("progress-recovered status message is cleared by the stale timer without a reaction entry", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const { discord, sends, deletions } = harness();
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			storePath,
			100,
		);
		// Restart during a live turn: only progress arrives, never arm(). The frame
		// adopts the persisted message without creating a reaction entry.
		await status.update(progress());
		expect(sends).toEqual([]);
		await eventually(() => deletions.includes("status-1"));
		expect(deletions).toEqual(["status-1"]);
	});
});

test("progress-scheduled status message is cleared by the stale timer without a reaction entry", async () => {
	await withTempHome(async (home) => {
		const { discord, sends, deletions } = harness();
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			join(home, "status-messages.json"),
			100,
		);
		// Restart with no persisted record: progress schedules and posts a status
		// without arm(), and the stale timer must still clear it.
		await status.update(progress());
		await eventually(() => sends.length === 1);
		await eventually(() => deletions.includes("status-1"));
		expect(deletions).toEqual(["status-1"]);
	});
});

test("clear while status post fetch is in flight never sends a message after turn end", async () => {
	await withTempHome(async (home) => {
		let releaseFetch!: () => void;
		const fetchGate = new Promise<void>((resolve) => {
			releaseFetch = resolve;
		});
		let fetchStarted = false;
		const sends: string[] = [];
		const deletions: string[] = [];
		const discord: DiscordClientLike = {
			channels: {
				fetch: async () => {
					fetchStarted = true;
					await fetchGate;
					return {
						send: async (payload: { content: string }) => {
							sends.push(payload.content);
							return { id: "late", edit: async () => {}, delete: async () => void deletions.push("late") };
						},
					};
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => fetchStarted);
		const cleared = status.clear("channel-1");
		releaseFetch();
		await cleared;
		await status.drain();
		expect(sends).toEqual([]);
		expect(deletions).toEqual([]);
	});
});

test("orphan cleanup skips a status message still owned by a live entry and gone errors count as deleted", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const deleted: string[] = [];
		let posted = false;
		const discord: DiscordClientLike = {
			channels: {
				fetch: async () => ({
					send: async () => {
						posted = true;
						return {
							id: "live-1",
							edit: async () => {},
							delete: async () => void deleted.push("live-1"),
						};
					},
					messages: {
						delete: async (id: string) => {
							deleted.push(id);
							throw Object.assign(new Error("Unknown Message"), { code: 10008 });
						},
					},
				}),
			},
		};
		const errors: string[] = [];
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => posted);
		await status.drain();
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		expect(deleted).toEqual([]);
		await status.clear("channel-1");
		expect(deleted).toEqual(["live-1"]);
		expect(errors).toEqual([]);

		// A persisted record whose message is already gone is treated as cleaned
		// even when Discord reports 10008 instead of deleting successfully.
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "gone-1": { conversationId: "channel-1", channelId: "channel-1" } },
			}),
		);
		const goneStatus = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, deleteRetries: 2, deleteRetryDelayMs: 1 },
			{},
			storePath,
			{ orphanReconcileMs: 0 },
		);
		expect(await goneStatus.cleanupOrphans()).toEqual({ deleted: 1, failed: 0 });
		expect(errors).toEqual([]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("status message edits carry mention suppression on both edit paths", async () => {
	await withTempHome(async (home) => {
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			join(home, "status-messages.json"),
			{ botUserId: () => "bot-1" },
		);
		status.arm("channel-1", undefined, "turn-1");
		await status.update(progress());
		await eventually(() => h.sends.length === 1);
		await Bun.sleep(2);
		await status.update(progress({ activity: { kind: "tool", label: "edit", detail: "Editing files" } }));
		await eventually(() => h.editPayloads.length === 1);
		expect(h.editPayloads[0]).toEqual({
			content: "edit · 1 min",
			allowedMentions: { parse: [] },
		});
		await status.clear("channel-1");

		// Channel-level messages.edit fallback after a restart reattaches a persisted id.
		const storePath = join(home, "status-messages-fallback.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "persisted-2": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const editPayloads: Array<{ content: string; allowedMentions?: unknown }> = [];
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => ({
					send: async () => ({ id: "unexpected" }),
					messages: {
						fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? undefined : []),
						edit: async (_id: string, payload: { content: string; allowedMentions?: unknown }) => {
							editPayloads.push(payload);
						},
						delete: async () => {},
					},
				}),
			},
		};
		const fallback = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		await fallback.update(progress());
		await eventually(() => editPayloads.length === 1);
		expect(editPayloads[0]).toEqual({
			content: "bash · 1 min",
			allowedMentions: { parse: [] },
		});
		await fallback.clear("channel-1");
	});
});

test("startup cleanup defers a persisted status so live progress reattaches it instead of deleting", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 40 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		// A restarted adapter has empty memory while the gateway turn continues.
		await status.update(progress({ turnId: "turn-1", activity: { kind: "thinking", label: "Planning" } }));
		await eventually(() => h.editPayloads.length === 1);
		expect(h.sends).toEqual([]);
		expect(h.deletions).toEqual([]);
		expect(h.edits).toEqual(["Planning · 1 min"]);
		expect(h.editPayloads[0]?.allowedMentions).toEqual({ parse: [] });
		// Grace expiry must not sweep the reattached live status message.
		await status.drain();
		expect(h.deletions).toEqual([]);
		await status.clear("channel-1");
		expect(h.deletions).toEqual(["status-1"]);
	});
});

test("startup cleanup removes a persisted orphan after the reconcile window when no live progress adopts it", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "orphan-1": { conversationId: "channel-1", channelId: "channel-1" } },
			}),
		);
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 1 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		await status.drain();
		expect(h.deletions).toEqual(["orphan-1"]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("startup reconciliation discovers a bot-authored post accepted before the send id was persisted", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "a".repeat(25);
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "Running tests · 1 min",
						createdAt: 10_000,
						turnId: "turn-1",
					},
				},
			}),
		);
		const h = harness({
			history: [
				{
					id: "human-1",
					author: { id: "human-1", bot: false },
					content: "Running tests · 1 min",
					createdAt: { getTime: () => 10_000 },
				},
				{
					id: "status-1",
					author: { id: "bot-1", bot: true },
					content: "Running tests · 1 min",
					nonce,
					createdTimestamp: 10_000,
				},
			],
		});
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 1, failed: 0 });
		expect(h.deletions).toEqual(["status-1"]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("startup reconciliation adopts a recovered post for a still-live turn from subsequent progress", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "b".repeat(25);
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "Running tests · 1 min",
						createdAt: 10_000,
						turnId: "turn-1",
					},
				},
			}),
		);
		const h = harness({
			history: [
				{
					id: "status-1",
					author: { id: "bot-1", bot: true },
					content: "Running tests · 1 min",
					nonce,
					createdTimestamp: 10_000,
				},
			],
		});
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 50 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		await status.update(progress({ activity: { kind: "thinking", label: "Planning" } }));
		await eventually(() => h.editPayloads.length === 1);
		expect(h.sends).toEqual([]);
		expect(h.deletions).toEqual([]);
		expect(h.edits).toEqual(["Planning · 1 min"]);
		await status.drain();
		expect(h.deletions).toEqual([]);
		await status.clear("channel-1");
		expect(h.deletions).toEqual(["status-1"]);
	});
});

test("a lost send response reconciles and deletes the accepted post immediately", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const history: unknown[] = [];
		const deletions: string[] = [];
		const errors: string[] = [];
		let sentNonce: string | undefined;
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => ({
					send: async (payload: { content: string; nonce?: string }) => {
						sentNonce = payload.nonce;
						history.push({
							id: "accepted-1",
							author: { id: "bot-1", bot: true },
							content: payload.content,
							nonce: payload.nonce,
							createdTimestamp: Date.now(),
						});
						throw new Error("socket reset after accept");
					},
					messages: {
						fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? undefined : history),
						delete: async (id: string) => void deletions.push(id),
						edit: async () => {},
					},
				}),
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => errors.some((line) => line.includes("post failed")));
		expect(sentNonce).toHaveLength(25);
		expect(deletions).toEqual(["accepted-1"]);
		await status.drain();
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("pending reconciliation rejects a mismatched nonce and retains the pending identity", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const now = Date.now();
		const pending = {
			conversationId: "channel-1",
			channelId: "channel-1",
			nonce: "a".repeat(25),
			content: "Running tests · 1 min",
			createdAt: now,
		};
		await writeFile(storePath, JSON.stringify({ version: 1, messages: {}, pending: { [pending.nonce]: pending } }));
		const h = harness({
			history: [
				{
					id: "status-1",
					author: { id: "bot-1", bot: true },
					content: "Running tests · 1 min",
					nonce: "b".repeat(25),
					createdTimestamp: now,
				},
			],
		});
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		expect(h.deletions).toEqual([]);
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(retained.pending?.[pending.nonce]).toEqual(pending);
	});
});

test("pending content fallback rejects human authors when no bot id is known", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const now = Date.now();
		const pending = {
			conversationId: "channel-1",
			channelId: "channel-1",
			nonce: "c".repeat(25),
			content: "Running tests · 1 min",
			createdAt: now,
		};
		await writeFile(storePath, JSON.stringify({ version: 1, messages: {}, pending: { [pending.nonce]: pending } }));
		const h = harness({
			history: [
				{
					id: "human-1",
					author: { id: "human-1", bot: false },
					content: "Running tests · 1 min",
					createdTimestamp: now,
				},
			],
		});
		h.discord.user = undefined;
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		expect(h.deletions).toEqual([]);
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(retained.pending?.[pending.nonce]).toEqual(pending);
	});
});

test("unmatched pending sends age out after the reconciliation window", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const oldNonce = "d".repeat(25);
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[oldNonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce: oldNonce,
						content: "Running tests · 1 min",
						createdAt: 1_000,
					},
				},
			}),
		);
		const h = harness({ history: [] });
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			() => 1_000 + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("an unmatched lost send response retains the pending identity for bounded retry", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness({ sendFailure: true, history: [] });
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		status.arm("channel-1");
		await status.update(progress());
		await eventually(() => h.errors.some((line) => line.includes("post failed")));
		await status.drain();
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(Object.keys(retained.pending ?? {})).toHaveLength(1);
		expect(h.deletions).toEqual([]);
	});
});

test("orphan sweep aborts deletion when live progress claims the persisted status mid-fetch", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1" } },
			}),
		);
		let releaseDeleteFetch!: () => void;
		const deleteFetchGate = new Promise<void>((resolve) => {
			releaseDeleteFetch = resolve;
		});
		let fetchCount = 0;
		let deleteFetchStarted = false;
		const edits: string[] = [];
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "",
			edit: async (payload: { content: string }) => {
				edits.push(payload.content);
			},
			delete: async () => void deletions.push("status-1"),
		};
		const channel = {
			send: async () => ({ id: "unexpected" }),
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : []),
				edit: async () => {},
				delete: async () => void deletions.push("status-1"),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					fetchCount++;
					if (fetchCount === 1) {
						deleteFetchStarted = true;
						await deleteFetchGate;
					}
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 1 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 0 });
		await eventually(() => deleteFetchStarted);
		// Live progress claims the conversation synchronously, then adopts the
		// persisted message while the sweep is waiting on Discord's channel fetch.
		await status.update(progress({ activity: { kind: "thinking", label: "Planning" } }));
		expect(edits).toEqual(["Planning · 1 min"]);
		releaseDeleteFetch();
		await status.drain();
		expect(deletions).toEqual([]);
		expect(
			(JSON.parse(await readFile(storePath, "utf8")) as { messages?: Record<string, unknown> }).messages,
		).toHaveProperty("status-1");
		await status.clear("channel-1");
		expect(deletions).toEqual(["status-1"]);
	});
});

test("final progress clears a persisted status even when the restarted adapter never adopted it", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const { discord, deletions } = harness();
		const status = new WorkingStatus(
			discord,
			{ error: () => {} },
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			storePath,
		);
		let emit: ((payload: ChatProgressPayload) => void) | undefined;
		const gateway: GatewayClientLike = {
			request: async <T>() => ({}) as T,
			onChatMessage: () => () => {},
			onChatProgress: (handler) => {
				emit = handler;
				return () => {};
			},
		};
		subscribeDiscordProgress(gateway, status, { error: () => {} });
		emit?.(progress({ final: true }));
		// The store write lands after the Discord delete, so wait for the durable state.
		await eventually(async () => !(await readFile(storePath, "utf8")).includes("status-1"));
		expect(deletions).toEqual(["status-1"]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("ReconnectingGateway reconciles persisted statuses from gateway activeTurns after subscribing to progress", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {
					"live-1": { conversationId: "channel-live", channelId: "channel-live" },
					"dead-1": { conversationId: "channel-dead", channelId: "channel-dead" },
				},
			}),
		);
		const h = harness();
		const status = new WorkingStatus(
			h.discord,
			h.log,
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			storePath,
		);
		const events: string[] = [];
		const client = {
			negotiatedCapabilities: [],
			request: async (verb: string) => {
				events.push(`request:${verb}`);
				if (verb === "gateway.status") {
					return {
						activeTurns: [
							{
								turnId: "turn-1",
								origin: { platform: "discord", kind: "channel", conversationId: "channel-live" },
							},
							{
								turnId: "turn-2",
								origin: { platform: "slack", kind: "channel", conversationId: "channel-slack" },
							},
						],
					};
				}
				return {};
			},
			onChatMessage: () => {
				events.push("chatMessage");
				return () => {};
			},
			onChatProgress: () => {
				events.push("chatProgress");
				return () => {};
			},
		};
		const gateway = new ReconnectingGateway(
			join(home, "unused.sock"),
			h.discord,
			{ tokenFile: "token", token: "redacted", configPath: "config", channels: {} } as never,
			undefined,
			status,
			join(home, "recovery-cursor.json"),
			() => ({ id: "bot-1" }),
			undefined,
			async () => {},
			undefined,
			undefined,
			undefined,
			undefined,
			undefined,
			async () => client as never,
		);
		await gateway.connect();
		await eventually(() => h.deletions.includes("dead-1"));
		expect(events.indexOf("chatProgress")).toBeGreaterThanOrEqual(0);
		expect(events.indexOf("chatProgress")).toBeLessThan(events.indexOf("request:gateway.status"));
		expect(h.deletions).toEqual(["dead-1"]);
		await eventually(async () => !(await readFile(storePath, "utf8")).includes("dead-1"));
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { messages?: Record<string, unknown> };
		expect(Object.keys(retained.messages ?? {})).toEqual(["live-1"]);
	});
});

test("ReconnectingGateway does not clean statuses on a failed initial connect and retries on reconnect", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "dead-1": { conversationId: "channel-dead", channelId: "channel-dead" } },
			}),
		);
		const h = harness();
		const status = new WorkingStatus(
			h.discord,
			h.log,
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			storePath,
		);
		const statusRequests: string[] = [];
		const goodClient = {
			negotiatedCapabilities: [],
			request: async (verb: string) => {
				statusRequests.push(verb);
				if (verb === "gateway.status") return { activeTurns: [] };
				return {};
			},
			onChatMessage: () => () => {},
			onChatProgress: () => () => {},
		};
		let attempts = 0;
		const gateway = new ReconnectingGateway(
			join(home, "unused.sock"),
			h.discord,
			{ tokenFile: "token", token: "redacted", configPath: "config", channels: {} } as never,
			undefined,
			status,
			join(home, "recovery-cursor.json"),
			() => ({ id: "bot-1" }),
			undefined,
			async () => {},
			undefined,
			undefined,
			undefined,
			undefined,
			undefined,
			async () => {
				attempts++;
				if (attempts === 1) throw new Error("initial handshake failed");
				return goodClient as never;
			},
		);
		await gateway.connect();
		await Bun.sleep(10);
		expect(statusRequests).toEqual([]);
		expect(h.deletions).toEqual([]);
		// The failed handshake schedules its own reconnect, which retries cleanup.
		await eventually(() => h.deletions.includes("dead-1"), 2_500);
		expect(attempts).toBeGreaterThanOrEqual(2);
		expect(statusRequests).toContain("gateway.status");
	});
});

test("ReconnectingGateway retries orphan reconciliation after a failed gateway.status call on the next connect", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "dead-1": { conversationId: "channel-dead", channelId: "channel-dead" } },
			}),
		);
		const h = harness();
		const status = new WorkingStatus(
			h.discord,
			h.log,
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			storePath,
		);
		const statusCalls: string[] = [];
		const failingClient = {
			negotiatedCapabilities: [],
			request: async (verb: string) => {
				if (verb === "gateway.status") {
					statusCalls.push("failing");
					throw new Error("status unavailable");
				}
				return {};
			},
			onChatMessage: () => () => {},
			onChatProgress: () => () => {},
		};
		const goodClient = {
			negotiatedCapabilities: [],
			request: async (verb: string) => {
				if (verb === "gateway.status") {
					statusCalls.push("good");
					return { activeTurns: [] };
				}
				return {};
			},
			onChatMessage: () => () => {},
			onChatProgress: () => () => {},
		};
		let attempt = 0;
		const gateway = new ReconnectingGateway(
			join(home, "unused.sock"),
			h.discord,
			{ tokenFile: "token", token: "redacted", configPath: "config", channels: {} } as never,
			undefined,
			status,
			join(home, "recovery-cursor.json"),
			() => ({ id: "bot-1" }),
			undefined,
			async () => {},
			undefined,
			undefined,
			undefined,
			undefined,
			undefined,
			async () => (++attempt === 1 ? failingClient : goodClient) as never,
		);
		const originalConsoleError = console.error;
		console.error = () => {};
		try {
			await gateway.connect();
			await eventually(() => statusCalls.includes("failing"));
			await Bun.sleep(10);
			expect(h.deletions).toEqual([]);
			await gateway.connect();
			await eventually(() => h.deletions.includes("dead-1"));
			expect(statusCalls).toEqual(["failing", "good"]);
		} finally {
			console.error = originalConsoleError;
		}
	});
});

test("ReconnectingGateway falls back to deferred orphan cleanup for an older gateway without activeTurns", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "dead-1": { conversationId: "channel-dead", channelId: "channel-dead" } },
			}),
		);
		const h = harness();
		const status = new WorkingStatus(
			h.discord,
			h.log,
			() => ({ id: "bot-1" }),
			Date.now,
			"off",
			{},
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			storePath,
			undefined,
			{ orphanReconcileMs: 20 },
		);
		const client = {
			negotiatedCapabilities: [],
			request: async (verb: string) => {
				if (verb === "gateway.status") return {};
				return {};
			},
			onChatMessage: () => () => {},
			onChatProgress: () => () => {},
		};
		const gateway = new ReconnectingGateway(
			join(home, "unused.sock"),
			h.discord,
			{ tokenFile: "token", token: "redacted", configPath: "config", channels: {} } as never,
			undefined,
			status,
			join(home, "recovery-cursor.json"),
			() => ({ id: "bot-1" }),
			undefined,
			async () => {},
			undefined,
			undefined,
			undefined,
			undefined,
			undefined,
			async () => client as never,
		);
		await gateway.connect();
		await eventually(() => h.deletions.includes("dead-1"), 2_000);
		expect(h.deletions).toEqual(["dead-1"]);
	});
});

test("final clear during persisted adoption does not install a deleted status entry", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		const update = status.update(progress({ turnId: "turn-1" }));
		const clear = status.clear("channel-1");
		await Promise.all([update, clear]);
		await status.drain();
		expect(h.deletions).toEqual(["status-1"]);
		expect(h.editPayloads).toEqual([]);
		expect(JSON.parse(await readFile(storePath, "utf8"))).toEqual({ version: 1, messages: {} });
	});
});

test("scan-failed pending reconciliation retains identities even past the age limit", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "e".repeat(25);
		const fresh = {
			conversationId: "channel-1",
			channelId: "channel-1",
			nonce,
			content: "bash · 1 min",
			createdAt: Date.now(),
		};
		await writeFile(storePath, JSON.stringify({ version: 1, messages: {}, pending: { [nonce]: fresh } }));
		const unreadable: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					throw new Error("channel unavailable");
				},
			},
		};
		const status = new ActivityStatusMessage(
			unreadable,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(retained.pending?.[nonce]).toEqual(fresh);

		// Even a pending identity past the age limit is not discarded while the
		// scan itself keeps failing: only a complete scan proves the post absent.
		const oldNonce = "f".repeat(25);
		const old = {
			conversationId: "channel-1",
			channelId: "channel-1",
			nonce: oldNonce,
			content: "bash · 1 min",
			createdAt: 1_000,
		};
		await writeFile(storePath, JSON.stringify({ version: 1, messages: {}, pending: { [oldNonce]: old } }));
		const oldStatus = new ActivityStatusMessage(
			unreadable,
			{ error: () => {} },
			() => 1_000 + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		expect(await oldStatus.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		const oldRetained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(oldRetained.pending?.[oldNonce]).toEqual(old);
	});
});

test("concurrent status posts in different conversations keep both persisted records", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async (channelId: string) => ({
					send: async () => ({
						id: `msg-${channelId}`,
						edit: async () => {},
						delete: async () => {},
					}),
				}),
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			Date.now,
			{ enabled: true, delayMs: 0, editThrottleMs: 100, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		for (const conversationId of ["channel-a", "channel-b"]) {
			status.arm(conversationId, undefined, `turn-${conversationId}`);
		}
		await Promise.all([
			status.update(
				progress({
					turnId: "turn-channel-a",
					origin: { platform: "discord", kind: "channel", conversationId: "channel-a" },
				}),
			),
			status.update(
				progress({
					turnId: "turn-channel-b",
					origin: { platform: "discord", kind: "channel", conversationId: "channel-b" },
				}),
			),
		]);
		await status.drain();
		const stored = JSON.parse(await readFile(storePath, "utf8")) as { messages?: Record<string, unknown> };
		expect(Object.keys(stored.messages ?? {}).sort()).toEqual(["msg-channel-a", "msg-channel-b"]);
	});
});

test("restarted adapter schedules a status when live progress has no persisted message", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		// No arm() and no persisted message: adapter restarted before the delay
		// elapsed and a later progress frame arrives with the turn already past it.
		await status.update(progress({ elapsedMs: 61_000 }));
		await status.drain();
		expect(h.sends).toEqual(["bash · 1 min"]);
		await eventually(async () => (await readFile(storePath, "utf8")).includes("status-1"));
		expect(JSON.parse(await readFile(storePath, "utf8"))).toMatchObject({
			messages: { "status-1": { conversationId: "channel-1", turnId: "turn-1" } },
		});
	});
});

test("concurrent progress frames after a restart post one status message", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		// No arm() and no persisted message: adapter restarted before the delay
		// elapsed and a later progress frame arrives with the turn already past it.
		await Promise.all([status.update(progress({ elapsedMs: 61_000 })), status.update(progress({ elapsedMs: 61_000 }))]);
		await status.drain();
		expect(h.sends).toEqual(["bash · 1 min"]);
		await eventually(async () => (await readFile(storePath, "utf8")).includes("status-1"));
		expect(JSON.parse(await readFile(storePath, "utf8"))).toMatchObject({
			messages: { "status-1": { conversationId: "channel-1", turnId: "turn-1" } },
		});
	});
});

test("restarted adapter schedules a delayed status when progress arrives before the delay", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 150, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		await status.update(progress({ elapsedMs: 100 }));
		expect(h.sends).toEqual([]);
		await eventually(() => h.sends.length === 1);
		await status.clear("channel-1");
		await status.drain();
		expect(h.deletions).toEqual(["status-1"]);
	});
});

test("allowed=false clear followed by allowed progress schedules a fresh status", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		status.arm("channel-1", undefined, "turn-1");
		await status.update(progress({ statusMessageAllowed: false }));
		await status.update(progress({ statusMessageAllowed: true, elapsedMs: 61_000 }));
		await status.drain();
		expect(h.sends).toEqual(["bash · 1 min"]);
		await eventually(async () => (await readFile(storePath, "utf8")).includes("status-1"));
		expect(JSON.parse(await readFile(storePath, "utf8"))).toMatchObject({
			messages: { "status-1": { conversationId: "channel-1", turnId: "turn-1" } },
		});
	});
});

test("final progress retries a scan-failed pending send and deletes an accepted post", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "g".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let channelAvailable = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
		};
		const channel = {
			send: async () => ({}),
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : [message]),
				delete: async (id: string) => void deletions.push(id),
				edit: async () => {},
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const errors: string[] = [];
		const status = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		// Past the age limit but scan-failed: the identity must stay unresolved.
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		const retained = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(Object.keys(retained.pending ?? {})).toEqual([nonce]);

		channelAvailable = true;
		await status.update(progress({ final: true }));
		await eventually(() => deletions.includes("status-1"));
		await status.drain();
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				pending?: Record<string, unknown>;
				messages?: Record<string, unknown>;
			};
			return stored.pending === undefined && Object.keys(stored.messages ?? {}).length === 0;
		});
		expect(deletions).toEqual(["status-1"]);
	});
});

test("connected progress retries a scan-failed pending send and adopts the recovered post", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "h".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let channelAvailable = false;
		const sends: string[] = [];
		const edits: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
			edit: async (payload: { content: string }) => void edits.push(payload.content),
			delete: async () => {},
		};
		const channel = {
			send: async (payload: { content: string }) => {
				sends.push(payload.content);
				return message;
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : [message]),
				delete: async () => {},
				edit: async (_id: string, payload: { content: string }) => void edits.push(payload.content),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		channelAvailable = true;
		await status.update(progress({ turnId: "turn-1", elapsedMs: 100 }));
		await eventually(() => edits.length === 1);
		expect(edits).toEqual(["bash · 0s"]);
		expect(sends).toEqual([]);
		const stored = JSON.parse(await readFile(storePath, "utf8")) as {
			pending?: Record<string, unknown>;
			messages?: Record<string, unknown>;
		};
		expect(stored.pending).toBeUndefined();
		expect(Object.keys(stored.messages ?? {})).toEqual(["status-1"]);
		await status.clear("channel-1");
	});
});

test("after a final clear with a still-failed scan, the pending identity retries and deletes the accepted post", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "j".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let channelAvailable = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
		};
		const channel = {
			send: async () => ({}),
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : [message]),
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 10 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		await status.update(progress({ final: true }));
		// The final clear retried while the scan still failed and retained the identity.
		const afterFinal = JSON.parse(await readFile(storePath, "utf8")) as { pending?: Record<string, unknown> };
		expect(Object.keys(afterFinal.pending ?? {})).toEqual([nonce]);
		channelAvailable = true;
		await eventually(() => deletions.includes("status-1"));
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				pending?: Record<string, unknown>;
				messages?: Record<string, unknown>;
			};
			return stored.pending === undefined && Object.keys(stored.messages ?? {}).length === 0;
		});
		expect(deletions).toEqual(["status-1"]);
	});
});

test("pending reconciliation retries on a bounded timer and sweeps the recovered orphan", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "i".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
					},
				},
			}),
		);
		let channelAvailable = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
		};
		const channel = {
			send: async () => ({}),
			messages: {
				fetch: async () => [message],
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 5 },
		);
		expect(await status.cleanupOrphans()).toEqual({ deleted: 0, failed: 1 });
		channelAvailable = true;
		await eventually(() => deletions.includes("status-1"));
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				pending?: Record<string, unknown>;
				messages?: Record<string, unknown>;
			};
			return stored.pending === undefined && Object.keys(stored.messages ?? {}).length === 0;
		});
		await status.drain();
		expect(deletions).toEqual(["status-1"]);
	});
});

test("pending recovery sweeps the recovered message when the startup live conversation set is empty", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "k".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let channelAvailable = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
		};
		const channel = {
			send: async () => ({}),
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : [message]),
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 5 },
		);
		expect(await status.cleanupOrphans({ liveConversations: new Set() })).toEqual({ deleted: 0, failed: 1 });
		expect(deletions).toEqual([]);
		channelAvailable = true;
		await eventually(() => deletions.includes("status-1"));
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				pending?: Record<string, unknown>;
				messages?: Record<string, unknown>;
			};
			return stored.pending === undefined && Object.keys(stored.messages ?? {}).length === 0;
		});
		await status.drain();
		expect(deletions).toEqual(["status-1"]);
	});
});

test("pending recovery keeps the recovered message when the conversation is still in the live set", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "l".repeat(25);
		const createdAt = 10_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let channelAvailable = false;
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
		};
		const channel = {
			send: async () => ({}),
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? message : [message]),
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: {
				fetch: async () => {
					if (!channelAvailable) throw new Error("channel unavailable");
					return channel;
				},
			},
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => createdAt + 24 * 60 * 60 * 1000,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 5 },
		);
		expect(await status.cleanupOrphans({ liveConversations: new Set(["channel-1"]) })).toEqual({
			deleted: 0,
			failed: 1,
		});
		channelAvailable = true;
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				pending?: Record<string, unknown>;
				messages?: Record<string, unknown>;
			};
			return stored.pending === undefined && Object.keys(stored.messages ?? {}).includes("status-1");
		});
		await status.drain();
		expect(deletions).toEqual([]);
	});
});

test("restart adopts the live turn's saved record and removes a stale failed-delete record without reposting", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const edits: Array<{ id: string; content: string }> = [];
		const sends: string[] = [];
		const deletions: string[] = [];
		const messages = new Map<
			string,
			{ id: string; edit: (payload: { content: string }) => Promise<void>; delete: () => Promise<void> }
		>();
		let sentCount = 0;
		let failDeleteOf: string | undefined = "msg-A";
		const channel = {
			send: async (payload: { content: string }) => {
				sends.push(payload.content);
				const id = sentCount++ === 0 ? "msg-A" : "msg-B";
				const message = {
					id,
					edit: async (editPayload: { content: string }) => {
						edits.push({ id, content: editPayload.content });
					},
					delete: async () => {
						if (failDeleteOf === id) throw Object.assign(new Error("delete failed"), { status: 500 });
						deletions.push(id);
					},
				};
				messages.set(id, message);
				return message;
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => (typeof target === "string" ? messages.get(target) : []),
				delete: async (id: string) => {
					if (failDeleteOf === id) throw Object.assign(new Error("delete failed"), { status: 500 });
					deletions.push(id);
				},
				edit: async (id: string, payload: { content: string }) => {
					edits.push({ id, content: payload.content });
				},
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: { fetch: async () => channel },
		};
		const errors: string[] = [];
		const first = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		first.arm("channel-1", undefined, "turn-A");
		await first.update(progress({ turnId: "turn-A" }));
		await eventually(() => sends.length === 1);
		await first.drain();
		// Turn A ended and its delete exhausted retries, so its durable record remains.
		await first.clear("channel-1");
		expect(errors.some((line) => line.includes("delete failed"))).toBe(true);
		// Turn B posts its own separate record while A's stale record is still stored.
		first.arm("channel-1", undefined, "turn-B");
		await first.update(progress({ turnId: "turn-B", elapsedMs: 5_000 }));
		await eventually(() => sends.length === 2);
		await first.drain();
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				messages: Record<string, { turnId?: string }>;
			};
			return (
				Object.keys(stored.messages).sort().join(",") === "msg-A,msg-B" && stored.messages["msg-B"]?.turnId === "turn-B"
			);
		});

		// Restart while turn B is still active; A's record can now be deleted.
		failDeleteOf = undefined;
		const restarted = new ActivityStatusMessage(
			discord,
			{ error: (line: string) => void errors.push(line) },
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1" },
		);
		await restarted.update(
			progress({
				turnId: "turn-B",
				elapsedMs: 6_000,
				activity: { kind: "tool", label: "edit" },
			}),
		);
		await eventually(() => edits.some((entry) => entry.id === "msg-B" && entry.content === "edit · 6s"));
		expect(sends).toHaveLength(2);
		expect(deletions).toEqual(["msg-A"]);
		expect(edits.some((entry) => entry.id === "msg-A")).toBe(false);
		await restarted.drain();
		await eventually(async () => {
			const stored = JSON.parse(await readFile(storePath, "utf8")) as {
				messages: Record<string, { turnId?: string }>;
			};
			return Object.keys(stored.messages).length === 1 && stored.messages["msg-B"]?.turnId === "turn-B";
		});
		await restarted.clear("channel-1");
		expect(deletions).toEqual(["msg-A", "msg-B"]);
	});
});

test("restart defers a replacement status while a pending send remains unresolved and adopts the recovered message", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "m".repeat(25);
		const createdAt = 10_000;
		const now = createdAt + 120_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let historyAvailable = false;
		const sends: string[] = [];
		const edits: Array<{ id: string; content: string }> = [];
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
			edit: async (payload: { content: string }) => void edits.push({ id: "status-1", content: payload.content }),
			delete: async () => void deletions.push("status-1"),
		};
		const channel = {
			send: async (payload: { content: string }) => {
				sends.push(payload.content);
				return { ...message, id: `unexpected-${sends.length}` };
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => {
					if (typeof target === "string") return target === "status-1" ? message : undefined;
					if (!historyAvailable) throw new Error("history unavailable");
					return [message];
				},
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: { fetch: async () => channel },
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => now,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		await status.update(progress({ turnId: "turn-1", elapsedMs: 61_000 }));
		await status.drain();
		expect(sends).toEqual([]);
		const whileUnresolved = JSON.parse(await readFile(storePath, "utf8")) as {
			pending?: Record<string, unknown>;
			messages?: Record<string, unknown>;
		};
		expect(Object.keys(whileUnresolved.pending ?? {})).toEqual([nonce]);
		expect(Object.keys(whileUnresolved.messages ?? {})).toEqual([]);

		historyAvailable = true;
		await status.update(
			progress({
				turnId: "turn-1",
				elapsedMs: 125_000,
				activity: { kind: "tool", label: "edit" },
			}),
		);
		await status.drain();
		await eventually(() => edits.some((entry) => entry.id === "status-1" && entry.content === "edit · 2 min"));
		expect(sends).toEqual([]);
		expect(deletions).toEqual([]);
		const reconciled = JSON.parse(await readFile(storePath, "utf8")) as {
			pending?: Record<string, unknown>;
			messages?: Record<string, { turnId?: string }>;
		};
		expect(reconciled.pending).toBeUndefined();
		expect(Object.keys(reconciled.messages ?? {})).toEqual(["status-1"]);
		expect(reconciled.messages?.["status-1"]?.turnId).toBe("turn-1");
		await status.clear("channel-1");
		expect(deletions).toEqual(["status-1"]);
	});
});

test("an original send that surfaces after a replacement was posted is deleted on the next frame", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		const nonce = "m".repeat(25);
		const createdAt = 10_000;
		const now = createdAt + 120_000;
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: {},
				pending: {
					[nonce]: {
						conversationId: "channel-1",
						channelId: "channel-1",
						nonce,
						content: "bash · 1 min",
						createdAt,
						turnId: "turn-1",
					},
				},
			}),
		);
		let historyAvailable = false;
		const sends: string[] = [];
		const deletions: string[] = [];
		const message = {
			id: "status-1",
			author: { id: "bot-1", bot: true },
			content: "bash · 1 min",
			nonce,
			createdTimestamp: createdAt,
			edit: async () => {},
			delete: async () => void deletions.push("status-1"),
		};
		const channel = {
			send: async (payload: { content: string }) => {
				sends.push(payload.content);
				return { ...message, id: `unexpected-${sends.length}` };
			},
			messages: {
				fetch: async (target: string | { limit?: number }) => {
					if (typeof target === "string") return target === "status-1" ? message : undefined;
					if (!historyAvailable) return [];
					return [message];
				},
				delete: async (id: string) => void deletions.push(id),
			},
		};
		const discord: DiscordClientLike = {
			user: { id: "bot-1" },
			channels: { fetch: async () => channel },
		};
		const status = new ActivityStatusMessage(
			discord,
			{ error: () => {} },
			() => now,
			{ enabled: true, delayMs: 60_000, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0, pendingReconcileRetryMs: 60_000 },
		);
		await status.update(progress({ turnId: "turn-1", elapsedMs: 61_000 }));
		await status.drain();
		expect(sends).toHaveLength(1);
		expect(deletions).toEqual([]);

		historyAvailable = true;
		await status.update(
			progress({
				turnId: "turn-1",
				elapsedMs: 125_000,
				activity: { kind: "tool", label: "edit" },
			}),
		);
		await status.drain();
		expect(sends).toHaveLength(1);
		expect(deletions).toEqual(["status-1"]);
		const stored = JSON.parse(await readFile(storePath, "utf8")) as { messages?: Record<string, unknown> };
		expect(Object.keys(stored.messages ?? {})).toEqual(["unexpected-1"]);
		await status.clear("channel-1");
	});
});

test("restart adopts a saved status for a follow-up armed entry instead of posting a duplicate", async () => {
	await withTempHome(async (home) => {
		const storePath = join(home, "status-messages.json");
		await writeFile(
			storePath,
			JSON.stringify({
				version: 1,
				messages: { "status-1": { conversationId: "channel-1", channelId: "channel-1", turnId: "turn-1" } },
			}),
		);
		const h = harness();
		const status = new ActivityStatusMessage(
			h.discord,
			h.log,
			Date.now,
			{ enabled: true, delayMs: 1, editThrottleMs: 1, deleteRetries: 0 },
			{},
			storePath,
			{ botUserId: () => "bot-1", orphanReconcileMs: 0 },
		);
		expect(await status.cleanupOrphans({ liveConversations: new Set(["channel-1"]) })).toEqual({
			deleted: 0,
			failed: 0,
		});
		// An accepted follow-up or edit re-arms the conversation during the live
		// turn before the first progress frame arrives after the restart.
		status.arm("channel-1", undefined, "turn-1");
		await Bun.sleep(5);
		await status.update(progress({ turnId: "turn-1" }));
		await status.drain();
		expect(h.sends).toEqual([]);
		await eventually(() => h.edits.some((content) => content === "bash · 1 min"));
		const stored = JSON.parse(await readFile(storePath, "utf8")) as { messages?: Record<string, unknown> };
		expect(Object.keys(stored.messages ?? {})).toEqual(["status-1"]);
		await status.clear("channel-1");
		expect(h.deletions).toEqual(["status-1"]);
	});
});
