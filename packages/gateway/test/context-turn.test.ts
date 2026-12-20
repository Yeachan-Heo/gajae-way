import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { initializeMemory } from "../src/memory/doctrine";
import { BUILT_IN_AXES } from "../src/memory/registry";
import { PERSONA_COMPACTION_TOKENS } from "../src/orchestrator/persona-session";
import type { SessionPort } from "../src/orchestrator/session-port";
import { buildSessionBootstrap } from "../src/persona/bootstrap";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromScript } from "./session-port.fake";

const ORIGIN = { platform: "discord", kind: "channel", conversationId: "context-turn" } as const;
const ORIGIN_KEY = "discord/channel/context-turn";
let directory = "";
let server: GatewayServer | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function config(): Promise<GatewayConfig> {
	directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-context-turn-")));
	return {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "context-turn": { engagement: "mention-open" } },
	};
}

async function connect(socketPath: string): Promise<{ send(value: unknown): void; frames: any[]; close(): void }> {
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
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
	return { send: (value) => socket.write(`${JSON.stringify(value)}\n`), frames, close: () => socket.end() };
}

async function waitUntil(predicate: () => boolean): Promise<void> {
	for (let attempt = 0; attempt < 400 && !predicate(); attempt++) await Bun.sleep(5);
	expect(predicate()).toBe(true);
}

function send(client: { send(value: unknown): void }, id: string, text: string): void {
	client.send({
		v: "0.1",
		type: "request",
		id,
		verb: "chat.send",
		params: {
			origin: ORIGIN,
			text,
			messageId: id,
			receivedAt: new Date().toISOString(),
			engagement: { mentioned: true, group: true, authorId: "owner", authorName: "bellman" },
		},
	});
}

async function start(
	gatewayConfig: GatewayConfig,
	database: Store,
	sessionPort: SessionPort,
	seed?: () => void,
): Promise<{ client: Awaited<ReturnType<typeof connect>> }> {
	const { bind, resume } = sessionPort;
	attachTestBrokerOwnership(database, sessionPort, join(gatewayConfig.home, "agent"));
	seed?.();
	server = await startUnixServer({
		config: gatewayConfig,
		database,
		sessionPort,
		onStop: () => {
			// A restart reuses the fake runtime, not wrappers bound to a closed DB.
			sessionPort.bind = bind;
			sessionPort.resume = resume;
			database.close();
		},
	});
	const client = await connect(gatewayConfig.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await waitUntil(() => client.frames.length >= 1);
	return { client };
}

test("failed turn preserves selected context; later successful text consumes it with trigger attribution once", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const turns: string[] = [];
	let attempts = 0;
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => {
			turns.push(text);
			if (attempts++ === 0) throw new Error("runtime failed before reply");
			return "success";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort, () => {
		database.transaction((tx) =>
			database.inbox.contextRecord(tx, {
				messageId: "context-bot",
				originKey: ORIGIN_KEY,
				authorId: "bot-2",
				authorName: "helper-bot",
				body: "current bounded bot context",
			}),
		);
	});

	send(client, "trigger-failed", "first owner request");
	await waitUntil(() =>
		client.frames.some((frame) => frame.event === "chat.message" && frame.payload.text.startsWith("[turn failed]")),
	);
	expect(
		database.inbox
			.contextUnread(ORIGIN_KEY)
			.map((row) => row.message_id)
			.sort(),
	).toEqual(["context-bot", "trigger-failed"]);

	send(client, "trigger-success", "second owner request");
	await waitUntil(() => turns.length === 2);
	expect(turns[1]).toContain("helper-bot (author:bot-2, msg:context-bot): current bounded bot context");
	expect(turns[1]).toContain("first owner request");
	expect(turns[1]?.match(/second owner request/g)).toHaveLength(1);
	await waitUntil(() => database.inbox.contextUnread(ORIGIN_KEY).length === 0);
	client.close();
});

test("successful intentional silence advances the context cursor", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async () => "[SILENT]",
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "silent-trigger", "read this but stay quiet");
	await waitUntil(() => database.inbox.contextUnread(ORIGIN_KEY).length === 0);
	expect(client.frames.filter((frame) => frame.event === "chat.message")).toHaveLength(0);
	client.close();
});

test("a delivered intermediate reply followed by runtime failure consumes the selected context and posts no failure notice", async () => {
	// The user saw an answer; the context it was written from is read, and a
	// "[turn failed]" after a visible reply would only be noise. Mid-work text
	// is visible only as the answer to a steered human message (#914).
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const steered = Promise.withResolvers<void>();
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, _preamble, _progress, options) => {
			await steered.promise;
			options?.onAssistantText?.("delivered intermediate reply");
			throw new Error("runtime failed after visible reply");
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort, () => {
		database.transaction((tx) =>
			database.inbox.contextRecord(tx, { messageId: "context-human", originKey: ORIGIN_KEY, body: "relevant context" }),
		);
	});
	send(client, "intermediate-trigger", "owner request");
	await waitUntil(() => sessionPort.sends.length === 1);
	send(client, "intermediate-steer", "any update?");
	await waitUntil(() => sessionPort.steers.length === 1);
	steered.resolve();
	const spoken = () => client.frames.filter((frame) => frame.event === "chat.message" && !frame.payload.reaction);
	await waitUntil(() => spoken().length > 0);
	await waitUntil(() => database.inbox.contextUnread(ORIGIN_KEY).length === 0);
	const messages = spoken();
	expect(messages.map((frame) => frame.payload.text)).toEqual(["delivered intermediate reply"]);
	client.close();
});

test("a chatty turn past the mid-work part budget still delivers its final answer and settles", async () => {
	// Twelve unsteered progress notes are work narration: none reaches chat
	// (#914), and the final answer still claims the terminal slot.
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, _preamble, _progress, options) => {
			for (let index = 1; index <= 12; index++) options?.onAssistantText?.(`progress note ${index}`);
			return "the final answer";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "chatty-trigger", "owner request");
	await waitUntil(() =>
		client.frames.some((frame) => frame.event === "chat.message" && frame.payload.text === "the final answer"),
	);
	await waitUntil(() => database.inbox.pendingCount(ORIGIN_KEY) === 0);
	const texts = client.frames.filter((frame) => frame.event === "chat.message").map((frame) => frame.payload.text);
	expect(texts.filter((text) => text.startsWith("progress note"))).toEqual([]);
	expect(texts.filter((text) => text === "the final answer")).toHaveLength(1);
	expect(database.inbox.turnRow(sessionPort.sends[0]!.opRef)?.terminal_delivery_id).not.toBeNull();
	client.close();
});

test("#247: every done trigger names the delivery that closed it or why none did", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const steered = Promise.withResolvers<void>();
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text, _preamble, _progress, options) => {
			if (text.includes("interim then silent")) {
				// Visible mid-work only as the answer to a steered human message (#914).
				await steered.promise;
				options?.onAssistantText?.("visible interim answer");
				return "[SILENT]";
			}
			if (text.includes("react only")) return "[REACT:👍]";
			if (text.includes("stay quiet")) return "[SILENT]";
			throw new Error("runtime failed before reply");
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	const settle = async (id: string, text: string, steer?: string) => {
		const turn = sessionPort.sends.length;
		send(client, id, text);
		await waitUntil(() => sessionPort.sends.length > turn);
		if (steer) {
			send(client, `${id}-steer`, steer);
			await waitUntil(() => sessionPort.steers.length === 1);
			steered.resolve();
		}
		const opRef = sessionPort.sends[turn]?.opRef ?? "";
		await waitUntil(() => database.inbox.turnRow(opRef)?.turn_state === "done");
		return database.inbox.turnRow(opRef)?.terminal_delivery_id ?? null;
	};
	const deliveryIdOf = (body: string) =>
		client.frames.find((frame) => frame.event === "chat.message" && frame.payload.text === body)?.payload.deliveryId;

	const interim = await settle("interim-silent", "interim then silent", "any update?");
	expect(JSON.parse(interim ?? "null")).toEqual({ 0: deliveryIdOf("visible interim answer") });
	const reaction = await settle("react-only", "react only");
	expect(JSON.parse(reaction ?? "null")).toEqual({ 0: deliveryIdOf("👍") });
	expect(JSON.parse((await settle("silent", "stay quiet")) ?? "null")).toEqual({ none: "silent" });
	expect(JSON.parse((await settle("failed", "fail please")) ?? "null")).toEqual({ none: "turn_failed" });
	expect(database.inbox.terminalLinkAudit(new Date(0).toISOString())).toEqual({ done: 4, unlinked: 0 });
	client.close();
});

test("an answer that quotes [SILENT] in markdown code is delivered, not settled as silent", async () => {
	// Live pilot 2026-09-29: two written answers explaining the gateway listed
	// "`[SILENT]`(답하지 않기)" as a protocol marker; the embedded-marker check
	// dropped the whole reply and the trigger closed as {"none":"silent"}.
	const answer = [
		"게이트웨이는 디스코드와 저 사이의 중계 서버예요.",
		"```\n디스코드 ⇄ adapter-discord ⇄ 게이트웨이 ⇄ [SILENT] ⇄ 제 세션\n```",
		"- **답장 표시**: 👀 리액션, 답글 지정, `[SILENT]`(답하지 않기) 같은 표시를 해석해요.",
	].join("\n");
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => (text.includes("quoted marker") ? answer : "answer then [SILENT]"),
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "quoted-silent", "quoted marker please");
	await waitUntil(() => sessionPort.sends.length === 1);
	const opRef = sessionPort.sends[0]?.opRef ?? "";
	await waitUntil(() => database.inbox.turnRow(opRef)?.turn_state === "done");
	const delivered = client.frames.filter((frame) => frame.event === "chat.message");
	expect(delivered.map((frame) => frame.payload.text)).toEqual([answer]);
	expect(JSON.parse(database.inbox.turnRow(opRef)?.terminal_delivery_id ?? "null")).toEqual({
		0: delivered[0]?.payload.deliveryId,
	});
	// A bare marker outside code still silences the part.
	send(client, "bare-silent", "bare marker");
	await waitUntil(() => sessionPort.sends.length === 2);
	const bareOpRef = sessionPort.sends[1]?.opRef ?? "";
	await waitUntil(() => database.inbox.turnRow(bareOpRef)?.turn_state === "done");
	expect(JSON.parse(database.inbox.turnRow(bareOpRef)?.terminal_delivery_id ?? "null")).toEqual({ none: "silent" });
	expect(client.frames.filter((frame) => frame.event === "chat.message")).toHaveLength(1);
	client.close();
});

test("a delivered intermediate reaction followed by runtime failure consumes the selected context", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, _preamble, _progress, options) => {
			options?.onAssistantText?.("[REACT:👍]");
			throw new Error("runtime failed after visible reaction");
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "reaction-trigger", "owner request");
	await waitUntil(() => client.frames.some((frame) => frame.event === "chat.message"));
	await waitUntil(() => database.inbox.contextUnread(ORIGIN_KEY).length === 0);
	const messages = client.frames.filter((frame) => frame.event === "chat.message");
	expect(messages).toHaveLength(1);
	expect(messages[0]?.payload.reaction).toMatchObject({ targetMessageId: "reaction-trigger", emoji: "👍" });
	client.close();
});

test("/new retires a pre-reset trigger queued behind an in-flight turn", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	let release: (() => void) | undefined;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => {
			turns.push(text);
			if (turns.length === 1) await gate;
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "running-trigger", "running owner request");
	await waitUntil(() => turns.length === 1);
	send(client, "queued-before-reset", "must never run after reset");
	await waitUntil(() => database.inbox.pendingCount(ORIGIN_KEY) === 1);
	send(client, "reset-while-busy", "/new");
	await waitUntil(() => client.frames.some((frame) => frame.type === "response" && frame.id === "reset-while-busy"));
	release?.();
	// The retired turn settles from status once released; the queued-behind
	// message rode into it as a steer and must never become a fresh turn.
	await waitUntil(() => database.inbox.pendingCount(ORIGIN_KEY) === 0);
	expect(turns).toHaveLength(1);
	client.close();
});

test("/new persists a floor that excludes pre-reset context after gateway restart", async () => {
	const gatewayConfig = await config();
	let database = await Store.open(gatewayConfig.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => {
			turns.push(text);
			return "ok";
		},
	});
	let { client } = await start(gatewayConfig, database, sessionPort, () => {
		database.transaction((tx) =>
			database.inbox.contextRecord(tx, { messageId: "pre-reset", originKey: ORIGIN_KEY, body: "old command" }),
		);
	});
	send(client, "reset-command", "/new");
	await waitUntil(() => client.frames.some((frame) => frame.type === "response" && frame.id === "reset-command"));
	client.close();
	await server?.stop();
	server = undefined;

	database = await Store.open(gatewayConfig.dbPath);
	({ client } = await start(gatewayConfig, database, sessionPort));
	send(client, "post-reset", "new session request");
	await waitUntil(() => turns.length === 1);
	expect(turns[0]).not.toContain("old command");
	expect(database.inbox.contextDiagnostics(ORIGIN_KEY).floorAt).not.toBeNull();
	client.close();
});

test("epoch bootstrap commits on first terminal success and is not repeated after restart", async () => {
	const gatewayConfig = await config();
	let database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	let { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "bootstrap-first", "first request");
	await waitUntil(() => preambles.length === 1);
	expect(preambles[0]).toContain("## Session bootstrap");
	expect(database.bindings.getSessionBootstrap(ORIGIN_KEY)).toMatchObject({
		epoch: 0,
		lastBootstrappedEpoch: 0,
		byteCount: expect.any(Number),
	});
	send(client, "bootstrap-second", "second request");
	await waitUntil(() => preambles.length === 2);
	expect(preambles[1]).not.toContain("## Session bootstrap");
	client.close();
	await server?.stop();
	server = undefined;

	database = await Store.open(gatewayConfig.dbPath);
	({ client } = await start(gatewayConfig, database, sessionPort));
	send(client, "bootstrap-after-restart", "after restart");
	await waitUntil(() => preambles.length === 3);
	expect(preambles[2]).not.toContain("## Session bootstrap");
	client.close();
});

test("startup replays a compacted turn with bootstrap even before its first send was written", async () => {
	const cfg = await config();
	const snapshot = join(directory, "before-write.db");
	let database = await Store.open(cfg.dbPath);
	const preambles: string[] = [];
	const port: SessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	let { client } = await start(cfg, database, port);
	send(client, "initial", "start");
	await waitUntil(() => database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch === 0);
	const original = port.send.bind(port);
	port.contextUsage = async () => ({ percent: 80, tokens: PERSONA_COMPACTION_TOKENS });
	port.runCompaction = async () => ({ status: "succeeded" });
	port.send = async (input) => {
		const db = new Database(cfg.dbPath);
		try {
			db.run("VACUUM INTO ?", [snapshot]);
		} finally {
			db.close();
		}
		return original(input);
	};
	send(client, "compact", "pending at crash");
	await waitUntil(() => preambles.length === 2);
	client.close();
	await server?.stop();
	server = undefined;

	port.send = original;
	port.contextUsage = async () => ({ percent: 3, tokens: 3000 });
	database = await Store.open(snapshot);
	expect(database.core.metaGet(`compaction-unresolved:${ORIGIN_KEY}`)).toBeUndefined();
	({ client } = await start({ ...cfg, dbPath: snapshot }, database, port));
	await waitUntil(() => preambles.length === 3);
	expect(preambles[2]?.match(/## Session bootstrap/g)).toHaveLength(1);
	send(client, "next", "after acceptance");
	await waitUntil(() => preambles.length === 4);
	expect(preambles[3]).not.toContain("## Session bootstrap");
	client.close();
});

test("a persisted epoch restores bootstrap on restart compaction and on context loss with an AGENTS.md edit", async () => {
	const gatewayConfig = await config();
	const agents = join(directory, "workspace", "AGENTS.md");
	await mkdir(join(directory, "workspace"), { recursive: true });
	await writeFile(agents, "original instructions");
	let database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	const sessionPort: SessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	let { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "initial", "first request");
	await waitUntil(() => database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch === 0);
	const marker = /bootstrap-id: (session-bootstrap:[a-f0-9]+)/.exec(preambles[0] ?? "")?.[1];
	expect(marker).toBeString();
	client.close();
	await server?.stop();
	server = undefined;

	database = await Store.open(gatewayConfig.dbPath);
	expect(database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch).toBe(0);
	let usage = { percent: 80, tokens: PERSONA_COMPACTION_TOKENS };
	sessionPort.contextUsage = async () => usage;
	sessionPort.runCompaction = async () => ({ status: "succeeded" });
	({ client } = await start(gatewayConfig, database, sessionPort));
	send(client, "compact", "first request after restart");
	await waitUntil(() => preambles.length === 2);
	expect(preambles[1]?.match(/## Session bootstrap/g)).toHaveLength(1);
	expect(preambles[1]).toContain(`bootstrap-id: ${marker}`);

	usage = { percent: 20, tokens: 50000 };
	send(client, "baseline", "new baseline");
	await waitUntil(() => preambles.length === 3);
	// Post-compaction usage was unknown; the accepted compacted send already
	// consumed the resend, and this readable sample only records the baseline.
	expect(preambles[2]).not.toContain("## Session bootstrap");

	client.close();
	await (server as GatewayServer | undefined)?.stop();
	server = undefined;
	database = await Store.open(gatewayConfig.dbPath);
	({ client } = await start(gatewayConfig, database, sessionPort));
	await writeFile(agents, "revised workspace instructions");
	usage = { percent: 10, tokens: 25000 };
	send(client, "shrink", "after context loss");
	await waitUntil(() => preambles.length === 4);
	expect(preambles[3]?.match(/## Session bootstrap/g)).toHaveLength(1);
	expect(preambles[3]).toContain(`bootstrap-id: ${marker}`);
	expect(preambles[3]?.match(/revised workspace instructions/g)).toHaveLength(1);
	client.close();
});

const PROJECT = (index: number) => `projects/p-${String(index).padStart(2, "0")}.md`;

/**
 * Leave the corpus the way a pre-upgrade gateway wrote it, after initialization
 * has already run: every axis heading is present but the map carries no
 * index-policy marker and `projects` holds only the 20 most recent pointers, so
 * the alphabetically first public project is missing from it.
 */
async function staleUpgradeMap(gatewayConfig: GatewayConfig): Promise<string> {
	const root = join(gatewayConfig.home, "memory");
	await initializeMemory(gatewayConfig.home);
	for (const axis of BUILT_IN_AXES) {
		await mkdir(join(root, axis.root), { recursive: true });
		for (const partition of axis.partitions) await mkdir(join(root, axis.root, partition), { recursive: true });
	}
	await writeFile(
		join(root, "projects/aie-zeitgeist.md"),
		"---\norigin-key: discord/channel/context-turn\nbootstrap-safe: public\n---\n# Aie zeitgeist\n",
	);
	// Same origin but not public: restored into the map, still withheld from a group
	// bootstrap by the existing visibility filter.
	await writeFile(
		join(root, "projects/private-notes.md"),
		"---\norigin-key: discord/channel/context-turn\n---\n# Private notes\n",
	);
	for (let index = 0; index < 20; index++) await writeFile(join(root, PROJECT(index)), `# project ${index}\n`);
	const headings = BUILT_IN_AXES.map((axis) => `## ${axis.id}`).join("\n\n");
	const listed = Array.from({ length: 20 }, (_, index) => `- [${PROJECT(index)}](${PROJECT(index)})`).join("\n");
	return `# Memory map\n\n${headings}\n\n${listed}\n`;
}

/**
 * Replace the canonical map through a second home whose memory root is a symlink
 * to the same corpus, which is how a competing writer reaches it after the turn's
 * own refresh has already run.
 */
async function replaceMapFromCompetingHome(gatewayConfig: GatewayConfig, map: string): Promise<void> {
	const secondHome = join(gatewayConfig.home, "second-home");
	await mkdir(secondHome, { recursive: true });
	await symlink(join(gatewayConfig.home, "memory"), join(secondHome, "memory"));
	await writeFile(join(secondHome, "memory", "MEMORY.md"), map);
}

/** Bootstrap the first home directly, with no server-side refresh in front of it. */
function directBuild(gatewayConfig: GatewayConfig) {
	return buildSessionBootstrap({
		home: gatewayConfig.home,
		origin: ORIGIN,
		epoch: 0,
		config: gatewayConfig,
		engagement: { mentioned: true, authorId: "owner", authorName: "bellman" },
		now: new Date("2026-08-28T12:00:00.000Z"),
	});
}

test("index policy upgrade restores the omitted project before the first turn's bootstrap reads the map", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const root = join(gatewayConfig.home, "memory");
	const preambles: string[] = [];
	const dailyAtBootstrap: string[][] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			// The map the bootstrap read was refreshed by initialization, not by a
			// capture that ran earlier in the turn.
			dailyAtBootstrap.push(await readdir(join(root, "daily")));
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	// Let startup's own initialization settle, then leave the corpus as a
	// pre-upgrade gateway did. Written after that settle, so only the turn path can
	// repair the map before the bootstrap reads it.
	const stale = await staleUpgradeMap(gatewayConfig);
	await writeFile(join(root, "MEMORY.md"), stale);

	send(client, "policy-upgrade-turn", "first request after the upgrade");
	await waitUntil(() => preambles.length === 1 && dailyAtBootstrap.length === 1);

	expect(preambles[0]).toContain("## Session bootstrap");
	expect(preambles[0]).toContain("projects/aie-zeitgeist.md");
	expect(preambles[0]).not.toContain("projects/private-notes.md");
	expect(dailyAtBootstrap[0]?.filter((name) => name.endsWith(".md"))).toEqual([]);
	client.close();
});

test("bootstrap repairs a map a competing writer replaced after the refresh has run", async () => {
	const gatewayConfig = await config();
	const stale = await staleUpgradeMap(gatewayConfig);
	await replaceMapFromCompetingHome(gatewayConfig, stale);

	const bootstrap = await directBuild(gatewayConfig);

	expect(bootstrap.diagnostics).not.toContain("MEMORY.md: stale_index_policy");
	expect(bootstrap.text).toContain("projects/aie-zeitgeist.md");
	expect(bootstrap.text).not.toContain("projects/private-notes.md");
});

test("bootstrap omits a stale map when its one repair attempt fails", async () => {
	const gatewayConfig = await config();
	const stale = await staleUpgradeMap(gatewayConfig);
	await replaceMapFromCompetingHome(gatewayConfig, stale);
	// Deterministic repair failure, no permission tricks: a built-in axis root
	// cannot be created while a regular file occupies that path.
	const root = join(gatewayConfig.home, "memory");
	await rm(join(root, "events"), { recursive: true, force: true });
	await writeFile(join(root, "events"), "not a directory");

	const bootstrap = await directBuild(gatewayConfig);

	expect(bootstrap.diagnostics).toContain("MEMORY.md: stale_index_policy");
	expect(bootstrap.text).not.toContain("### Memory navigation map");
	expect(bootstrap.text).not.toContain("### Associated project/task/handoff pointers");
	expect(bootstrap.text).not.toContain("projects/aie-zeitgeist.md");
});

test("a failed memory refresh before bootstrap still runs the turn", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	const root = join(gatewayConfig.home, "memory");
	// Let startup's initialization settle, then make regeneration impossible: the
	// atomic rename cannot replace a directory, so the pre-bootstrap refresh rejects.
	await initializeMemory(gatewayConfig.home);
	await rm(join(root, "MEMORY.md"), { force: true });
	await mkdir(join(root, "MEMORY.md"), { recursive: true });

	send(client, "refresh-failure", "first request after a broken map");
	// The bootstrap already degrades an unreadable map to diagnostics, so a failed
	// refresh must be logged and skipped rather than dropping the turn.
	await waitUntil(() => preambles.length === 1);
	expect(preambles[0]).toContain("## Session bootstrap");
	client.close();
});

test("pre-success failure retries the same stable bootstrap and intentional silence commits it", async () => {
	const gatewayConfig = await config();
	let database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	let attempt = 0;
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			if (attempt++ === 0) throw new Error("failed before delivery");
			return "[SILENT]";
		},
	});
	let { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "bootstrap-fail", "first request");
	await waitUntil(() =>
		client.frames.some((frame) => frame.event === "chat.message" && frame.payload.text.startsWith("[turn failed]")),
	);
	expect(database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch).toBe(-1);
	client.close();
	await server?.stop();
	server = undefined;
	database = await Store.open(gatewayConfig.dbPath);
	({ client } = await start(gatewayConfig, database, sessionPort));
	send(client, "bootstrap-retry", "retry request");
	await waitUntil(() => preambles.length === 2);
	const marker = /bootstrap-id: (session-bootstrap:[a-f0-9]+)/.exec(preambles[0] ?? "")?.[1];
	expect(marker).toBeString();
	expect(preambles[1]).toContain(`bootstrap-id: ${marker}`);
	await waitUntil(() => database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch === 0);
	expect(
		client.frames.filter((frame) => frame.event === "chat.message" && frame.payload?.text === "[SILENT]"),
	).toHaveLength(0);
	client.close();
});

test("intermediate delivery failure keeps bootstrap pending but consumes the body before stable-marker retry", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const attempts: Array<{ text: string; preamble: string }> = [];
	let first = true;
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text, preamble, _progress, options) => {
			attempts.push({ text, preamble: preamble ?? "" });
			if (first) {
				first = false;
				options?.onAssistantText?.("visible answer");
				throw new Error("failed after delivery");
			}
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "bootstrap-visible-fail", "body that must not replay");
	// The visible answer ships (no mid-work gate); the failure after it posts no
	// notice. The turn is over once the trigger row settles.
	await waitUntil(() => client.frames.some((frame) => frame.event === "chat.message"));
	await waitUntil(() => database.inbox.pendingCount(ORIGIN_KEY) === 0);
	expect(database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch).toBe(-1);
	send(client, "bootstrap-visible-retry", "next body");
	await waitUntil(() => attempts.length === 2);
	const marker = /bootstrap-id: (session-bootstrap:[a-f0-9]+)/.exec(attempts[0]?.preamble ?? "")?.[1];
	expect(attempts[1]?.preamble).toContain(`bootstrap-id: ${marker}`);
	expect(attempts[1]?.text).toContain("body that must not replay");
	expect(attempts[1]?.text.match(/next body/g)).toHaveLength(1);
	client.close();
});

test("/new atomically establishes a fresh floor and pending epoch bootstrap", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	send(client, "before-reset-success", "before reset");
	await waitUntil(() => database.bindings.getSessionBootstrap(ORIGIN_KEY)?.lastBootstrappedEpoch === 0);
	send(client, "bootstrap-reset", "/new");
	await waitUntil(() => database.bindings.getSessionRecord(ORIGIN_KEY)?.epoch === 1);
	expect(database.bindings.getSessionBootstrap(ORIGIN_KEY)).toMatchObject({ epoch: 1, lastBootstrappedEpoch: 0 });
	expect(database.inbox.contextDiagnostics(ORIGIN_KEY).floorAt).not.toBeNull();
	send(client, "after-reset-success", "after reset");
	await waitUntil(() => preambles.length === 2);
	expect(preambles[1]).toContain("epoch: 1");
	expect(preambles[1]).toContain("## Session bootstrap");
	client.close();
});

test("persistent sessions do not auto-rotate on a turn count", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const preambles: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, _text, preamble) => {
			preambles.push(preamble ?? "");
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	for (let turn = 0; turn < 3; turn++) {
		send(client, `persistent-${turn}`, `turn ${turn}`);
		await waitUntil(() => preambles.length === turn + 1);
	}
	expect(database.bindings.getSessionRecord(ORIGIN_KEY)?.epoch).toBe(0);
	expect(preambles.filter((preamble) => preamble.includes("## Session bootstrap"))).toHaveLength(1);
	client.close();
});

test("gateway startup prunes old consumed context even when the database was quiet", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async () => "ok",
	});
	const { client } = await start(gatewayConfig, database, sessionPort, () => {
		const raw = new Database(gatewayConfig.dbPath);
		raw
			.query(
				"INSERT INTO conversation_context (message_id, origin_key, body, received_at, consumed_at) VALUES (?, ?, ?, ?, ?)",
			)
			.run(
				"quiet-old",
				ORIGIN_KEY,
				"old private body",
				new Date(Date.now() - 8 * 24 * 60 * 60 * 1000).toISOString(),
				new Date().toISOString(),
			);
		raw.close();
	});
	const inspected = new Database(gatewayConfig.dbPath, { readonly: true });
	expect(inspected.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM conversation_context").get()?.n).toBe(0);
	inspected.close();
	client.close();
});

function unreadBlock(text: string): string {
	const start = text.indexOf("[Unread messages in this conversation since your last reply]");
	if (start < 0) return "";
	const end = text.indexOf("\n\n", start);
	return text.slice(start, end < 0 ? undefined : end);
}

test("issue #409: /new carries the messages of turns that failed after the last answer", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const texts: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => {
			texts.push(text);
			if (text.includes("will fail")) throw new Error("intentional failure");
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);
	const reset = async (id: string) => {
		send(client, id, "/new");
		await waitUntil(() => client.frames.some((frame) => frame.type === "response" && frame.id === id));
	};

	send(client, "msg1", "message one - answered");
	await waitUntil(() => texts.length === 1);
	await reset("reset-1");
	send(client, "msg2", "message two - will fail");
	await waitUntil(() => texts.length === 2);
	await waitUntil(() => client.frames.some((frame) => JSON.stringify(frame).includes("[turn failed]")));
	await reset("reset-2");
	send(client, "msg3", "message three - after reset");
	await waitUntil(() => texts.length === 3);

	const unread = unreadBlock(texts[2]!);
	expect(unread).toContain("message two - will fail");
	expect(unread).not.toContain("message one - answered");
	expect(texts[2]).not.toContain("expired outside floor");
	client.close();
});

test("issue #409: /new after every turn was answered carries nothing", async () => {
	const gatewayConfig = await config();
	const database = await Store.open(gatewayConfig.dbPath);
	const texts: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => ({ sessionId: `session-${key}-${epoch}` }),
		respond: async (_session, text) => {
			texts.push(text);
			return "ok";
		},
	});
	const { client } = await start(gatewayConfig, database, sessionPort);

	send(client, "msg1", "message one");
	await waitUntil(() => texts.length === 1);
	send(client, "reset-command", "/new");
	await waitUntil(() => client.frames.some((frame) => frame.type === "response" && frame.id === "reset-command"));
	send(client, "msg2", "message two - after reset");
	await waitUntil(() => texts.length === 2);

	expect(unreadBlock(texts[1]!)).toBe("");
	client.close();
});
