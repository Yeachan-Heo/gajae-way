import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { preparePromptImages } from "@gajae-gateway/images";
import type { GatewayConfig } from "../src/config";
import { draftScore, speechGateApplies } from "../src/engagement/speech-gate";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort, sessionPortFromResponder } from "./session-port.fake";

const OWNER = "owner-1";
const NARRATION = "기술 질문이라 채널에는 안 올리고, 오늘 기록만 남깁니다.";
const ANSWER = "그 에러는 dmPolicy가 owner-only라서 그렇습니다.";
const VALID_PROMPT_PNG = Uint8Array.from(
	Buffer.from(
		"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
		"base64",
	),
);

/**
 * A stand-in for the gate model. The value questions (5 of them) answer with
 * `valueHelp` for `help`; the draft questions (2) read "does it respond" as
 * no for the narration line and yes for anything else.
 */
let valueHelp = 0.9;
let valueGate: Promise<void> | undefined;
let valueGateStarted: (() => void) | undefined;
let gate: ReturnType<typeof Bun.serve> | undefined;
const drafts: string[] = [];
const saved: Record<string, string | undefined> = {};
const ENV = ["KEV_SHADOW_URL", "KEV_SHADOW_TOKEN", "KEV_GATE_MODE"] as const;

let directory = "";
let server: GatewayServer | undefined;
const logs: string[] = [];
const consoleInfo = console.info;

beforeEach(() => {
	for (const name of ENV) saved[name] = process.env[name];
	delete process.env.KEV_SHADOW_TOKEN;
	valueHelp = 0.9;
	valueGate = undefined;
	valueGateStarted = undefined;
	drafts.length = 0;
	logs.length = 0;
	gate = Bun.serve({
		port: 0,
		async fetch(request) {
			const body = (await request.json()) as { state: string; questions: unknown[] };
			if (body.questions.length === 2) {
				drafts.push(body.state);
				const yes = body.state.includes(NARRATION) ? 0.1 : 0.9;
				return Response.json({ probs: [0, 1].map(() => [1 - yes, yes]) });
			}
			if (valueGate) {
				const started = valueGateStarted;
				valueGateStarted = undefined;
				started?.();
				await valueGate;
			}
			return Response.json({
				probs: [
					[1 - valueHelp, valueHelp],
					[0.9, 0.1],
					[0.9, 0.1],
					[0.9, 0.1],
					[0.9, 0.1],
				],
			});
		},
	});
	process.env.KEV_SHADOW_URL = `http://127.0.0.1:${gate.port}`;
	process.env.KEV_GATE_MODE = "enforce";
	console.info = (...args: unknown[]) => {
		logs.push(args.map(String).join(" "));
	};
});

afterEach(async () => {
	console.info = consoleInfo;
	await server?.stop();
	server = undefined;
	gate?.stop(true);
	gate = undefined;
	for (const name of ENV) {
		if (saved[name] === undefined) delete process.env[name];
		else process.env[name] = saved[name];
	}
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

test("only unaddressed human traffic from someone other than the owner is gated", () => {
	const ambient = { originKind: "channel", authorId: "human-1", ownerId: OWNER };
	expect(speechGateApplies(ambient)).toBe(true);
	expect(speechGateApplies({ ...ambient, mentioned: true })).toBe(false);
	expect(speechGateApplies({ ...ambient, replyToSelf: true })).toBe(false);
	expect(speechGateApplies({ ...ambient, threadFollowUp: true })).toBe(false);
	expect(speechGateApplies({ ...ambient, authorId: OWNER })).toBe(false);
	expect(speechGateApplies({ ...ambient, authorIsBot: true })).toBe(false);
	expect(speechGateApplies({ ...ambient, originKind: "dm" })).toBe(false);
});

test("the gate is opt-in and needs the gate model", () => {
	const ambient = { originKind: "channel", authorId: "human-1", ownerId: OWNER };
	process.env.KEV_GATE_MODE = "shadow";
	expect(speechGateApplies(ambient)).toBe(false);
	delete process.env.KEV_GATE_MODE;
	expect(speechGateApplies(ambient)).toBe(false);
	process.env.KEV_GATE_MODE = "enforce";
	delete process.env.KEV_SHADOW_URL;
	expect(speechGateApplies(ambient)).toBe(false);
});

test("a missing draft verdict reads as a response, never as narration", () => {
	expect(draftScore([])).toBe(1);
	expect(draftScore([0.1, 0.2])).toBeCloseTo(0.15);
});

async function openChannel(
	reply: string,
	platform: "discord" | "slack" = "discord",
	scripted?: ScriptedSessionPort,
): Promise<{
	send(text: string, engagement: object): Promise<any[]>;
	post(text: string, engagement: object): void;
	start(text: string, engagement: object, messageId: string, images?: readonly unknown[]): string;
	response(id: string): Promise<any>;
	request(verb: string, params: unknown): Promise<any>;
	waitUntil(predicate: () => boolean, message: string): Promise<void>;
	frames: any[];
	database: Store;
}> {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-speech-gate-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: {
			[platform === "discord" ? "chan-1" : `${platform}:chan-1`]: { engagement: "open" },
		},
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "d-owner", peerId: OWNER } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort =
		scripted ??
		sessionPortFromResponder({
			bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
			respond: async () => reply,
		});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: config.socketPath,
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
		`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], adapter: { platform } } })}\n`,
	);
	for (let attempt = 0; attempt < 60 && frames.length < 1; attempt++) await Bun.sleep(5);
	let sequence = 0;
	const post = (text: string, engagement: object): void => {
		const id = `c${++sequence}`;
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id,
				verb: "chat.send",
				params: {
					origin: { platform, kind: "channel", conversationId: "chan-1" },
					text,
					messageId: `m${sequence}`,
					engagement: { group: true, mentioned: false, ...engagement },
				},
			})}\n`,
		);
	};
	const waitUntil = async (predicate: () => boolean, message: string): Promise<void> => {
		for (let attempt = 0; attempt < 600; attempt++) {
			if (predicate()) return;
			await Bun.sleep(5);
		}
		expect(predicate(), message).toBe(true);
	};
	return {
		frames,
		database,
		post,
		waitUntil,
		async send(text, engagement) {
			post(text, engagement);
			for (let attempt = 0; attempt < 100; attempt++) await Bun.sleep(5);
			return frames;
		},
		start(text, engagement, messageId, images) {
			const id = `c${++sequence}`;
			socket.write(
				`${JSON.stringify({
					v: "0.1",
					type: "request",
					id,
					verb: "chat.send",
					params: {
						origin: { platform: "discord", kind: "channel", conversationId: "chan-1" },
						text,
						messageId,
						engagement: { group: true, mentioned: false, ...engagement },
						...(images ? { images } : {}),
					},
				})}\n`,
			);
			return id;
		},
		async response(id) {
			for (let attempt = 0; attempt < 400; attempt++) {
				const found = frames.find((frame) => frame.type === "response" && frame.id === id);
				if (found) return found;
				await Bun.sleep(5);
			}
			throw new Error(`timed out waiting for response ${id}`);
		},
		async request(verb, params) {
			const id = `q${++sequence}`;
			socket.write(`${JSON.stringify({ v: "0.1", type: "request", id, verb, params })}\n`);
			for (let attempt = 0; attempt < 400; attempt++) {
				const found = frames.find((frame) => frame.type === "response" && frame.id === id);
				if (found) return found;
				await Bun.sleep(5);
			}
			throw new Error(`timed out waiting for response ${id}`);
		},
	};
}

async function bounded<T>(promise: Promise<T>, ms = 8_000): Promise<T> {
	return Promise.race([
		promise,
		Bun.sleep(ms).then(() => {
			throw new Error("Timed out waiting for gate progress");
		}),
	]);
}

const messages = (frames: any[]) =>
	frames.filter((frame) => frame.type === "event" && frame.event === "chat.message").map((frame) => frame.payload.text);

test("abstention narration on ambient traffic never reaches the channel, and the drop is logged", async () => {
	const room = await openChannel(NARRATION);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([]);
	expect(logs.some((line) => line.includes("speech-gate drop") && line.includes(NARRATION))).toBe(true);
});

test("a gated ambient turn drops MEDIA from a suppressed part after spoken parts are rejected", async () => {
	const room = await openChannel(`${NARRATION}\n[BREAK]\n[SILENT] internal note\nMEDIA:/tmp/report.txt`);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([]);
});

test("a gated ambient turn does not deliver a media-only suppressed part", async () => {
	const room = await openChannel("[SILENT] internal note\nMEDIA:/tmp/report.txt");
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([]);
});

test("a gated ambient turn drops a file-only part when its spoken parts were rejected", async () => {
	for (const reply of [
		`${NARRATION}\n[BREAK]\nMEDIA:/tmp/report.txt`,
		"[SILENT] internal note\n[BREAK]\nMEDIA:/tmp/report.txt",
	])
		for (const platform of ["discord", "slack"] as const) {
			const room = await openChannel(reply, platform);
			const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
			expect(messages(frames)).toEqual([]);
			await server?.stop();
			server = undefined;
		}
});

test("a gated file-only reply that dropped nothing is judged and delivered", async () => {
	const room = await openChannel("MEDIA:/tmp/report.txt");
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual(["MEDIA:/tmp/report.txt"]);
	expect(drafts).toHaveLength(1);
});

test("a gated ambient turn drops ledger files from a rejected spoken part", async () => {
	const room = await openChannel(`${NARRATION}\nMEDIA:/tmp/report.txt`, "slack");
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([]);
});

test("a gated ambient turn drops ledger files from a suppressed part", async () => {
	const room = await openChannel("[SILENT] internal note\nMEDIA:/tmp/report.txt", "slack");
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([]);
});

test("a gated ambient turn keeps authorized prose but drops silent-part MEDIA", async () => {
	const room = await openChannel(`${ANSWER}\n[BREAK]\n[SILENT] internal note\nMEDIA:/tmp/report.txt`);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([ANSWER]);
});

test("a gated ambient turn keeps a file-only part beside authorized prose", async () => {
	const room = await openChannel(`${ANSWER}\n[BREAK]\nMEDIA:/tmp/report.txt`);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([ANSWER, "MEDIA:/tmp/report.txt"]);
});

test("a file from gated mid-work speech follows the verdicts of its own part and the final answer", async () => {
	for (const [midWork, terminal, expected] of [
		["그 에러 로그를 정리했습니다.\nMEDIA:/tmp/held.txt", ANSWER, [ANSWER, "MEDIA:/tmp/held.txt"]],
		[`${NARRATION}\nMEDIA:/tmp/held.txt`, ANSWER, [ANSWER]],
		["[SILENT] note\nMEDIA:/tmp/held.txt", ANSWER, [ANSWER]],
		["그 에러 로그를 정리했습니다.\nMEDIA:/tmp/held.txt", NARRATION, []],
		["그 에러 로그를 정리했습니다.\nMEDIA:/tmp/held.txt", "[SILENT]", []],
	] as const) {
		const port = new ScriptedSessionPort({ onBind: () => crypto.randomUUID() });
		const room = await openChannel("", "discord", port);
		room.post("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
		await room.waitUntil(() => port.sends.length > 0, "persona turn was not sent");
		const send = port.sends[0]!;
		const suppressedBefore = logs.filter((line) => line.startsWith("gateway mid-work speech suppressed ")).length;
		port.emitAssistant(send.sessionId, midWork, "mid-work", send.opRef);
		await room.waitUntil(
			() => logs.filter((line) => line.startsWith("gateway mid-work speech suppressed ")).length > suppressedBefore,
			"mid-work speech was not held",
		);
		expect(messages(room.frames)).toEqual([]);
		port.complete(send.opRef, terminal);
		// The terminal progress frame is written after every chat.message, so
		// observing it proves the turn's frames have all reached the client.
		await room.waitUntil(
			() =>
				room.frames.some(
					(frame) => frame.type === "event" && frame.event === "chat.progress" && frame.payload?.final === true,
				),
			"turn did not finish",
		);
		expect(messages(room.frames)).toEqual([...expected]);
		await server?.stop();
		server = undefined;
	}
});

test("a gated file named by both a silent and an authorized part is delivered", async () => {
	const room = await openChannel(
		`[SILENT] note\nMEDIA:/tmp/report.txt\n[BREAK]\n${ANSWER}\nMEDIA:/tmp/report.txt`,
		"slack",
	);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	const sent = messages(frames);
	expect(sent[0]).toBe(ANSWER);
	// The path does not exist, so the upload attempt shows up as a notice.
	expect(sent[1]).toContain("(file not sent: report.txt");
});

test("a gated ambient turn keeps authorized prose but drops a suppressed ledger file", async () => {
	const room = await openChannel(`${ANSWER}\n[BREAK]\n[SILENT] internal note\nMEDIA:/tmp/report.txt`, "slack");
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([ANSWER]);
});

test("a real reply on ambient traffic is judged and delivered", async () => {
	const room = await openChannel(ANSWER);
	const frames = await room.send("DM이 안 먹혀요 왜죠", { authorId: "human-1" });
	expect(messages(frames)).toEqual([ANSWER]);
	expect(drafts).toHaveLength(1);
});

test("a message the value score would skip opens no turn", async () => {
	valueHelp = 0.1;
	const room = await openChannel(ANSWER);
	const frames = await room.send("ㅋㅋㅋ", { authorId: "human-1" });
	const response = frames.find((frame) => frame.type === "response" && frame.id === "c1");
	expect(response.result).toEqual({ turnId: null, engaged: false });
	expect(messages(frames)).toEqual([]);
	expect(logs.some((line) => line.includes("speech-gate skip"))).toBe(true);
});

test("a mention is never gated, whatever the persona says", async () => {
	valueHelp = 0.1;
	const room = await openChannel(NARRATION);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1", mentioned: true });
	expect(messages(frames)).toEqual([NARRATION]);
	expect(drafts).toHaveLength(0);
});

test("the owner is never gated, whatever the persona says", async () => {
	valueHelp = 0.1;
	const room = await openChannel(NARRATION);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: OWNER });
	expect(messages(frames)).toEqual([NARRATION]);
	expect(drafts).toHaveLength(0);
});

test("shadow mode measures but changes nothing", async () => {
	process.env.KEV_GATE_MODE = "shadow";
	valueHelp = 0.1;
	const room = await openChannel(NARRATION);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([NARRATION]);
	expect(drafts).toHaveLength(0);
});

test("an unreachable gate model fails open", async () => {
	gate?.stop(true);
	valueHelp = 0.1;
	const room = await openChannel(NARRATION);
	const frames = await room.send("GJC 모델 설정 어디서 바꿈?", { authorId: "human-1" });
	expect(messages(frames)).toEqual([NARRATION]);
});

test("a decline receipt persisted while the pre-turn gate awaits blocks final admission", async () => {
	valueHelp = 0.9;
	let releaseGate!: () => void;
	let markGateStarted!: () => void;
	valueGate = new Promise<void>((resolve) => {
		releaseGate = resolve;
	});
	const started = new Promise<void>((resolve) => {
		markGateStarted = resolve;
	});
	valueGateStarted = markGateStarted;
	const room = await openChannel(ANSWER);
	const pendingTurn = room.start("GJC 설정 뭐로 되어 있어?", { authorId: "human-1" }, "msg-gate-race");
	await bounded(started);
	const contextOnly = room.start(
		"look at this screenshot",
		{ authorId: "human-1", contextOnly: true },
		"msg-gate-race",
	);
	expect((await room.response(contextOnly)).result).toEqual({ turnId: null, engaged: false });
	expect(room.frames.some((frame) => frame.type === "response" && frame.id === pendingTurn)).toBe(false);
	releaseGate();
	valueGate = undefined;
	expect((await room.response(pendingTurn)).result).toEqual({ turnId: null, engaged: false });
	expect(messages(room.frames)).toEqual([]);
	expect(room.database.inbox.admissionMessage("msg-gate-race")).toBeUndefined();
});

test("an engaged image gate persists a pending marker before awaiting and settles it durably", async () => {
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	valueHelp = 0.1;
	let releaseGate!: () => void;
	let markGateStarted!: () => void;
	valueGate = new Promise<void>((resolve) => {
		releaseGate = resolve;
	});
	const started = new Promise<void>((resolve) => {
		markGateStarted = resolve;
	});
	valueGateStarted = markGateStarted;
	const room = await openChannel(ANSWER);
	const pending = room.start("look at this screenshot", { authorId: "human-1" }, "msg-gate-image", images);
	await bounded(started);
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-image", "discord/channel/chan-1")).toBe(true);
	expect(room.database.inbox.chatDeclinedReceipt("discord", "msg-gate-image")).toBeUndefined();
	releaseGate();
	valueGate = undefined;
	expect((await room.response(pending)).result).toEqual({ turnId: null, engaged: false });
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-image", "discord/channel/chan-1")).toBe(false);
	expect(room.database.inbox.chatDeclinedReceipt("discord", "msg-gate-image")).toBe("discord/channel/chan-1");
	expect(messages(room.frames)).toEqual([]);
	expect(room.database.inbox.admissionMessage("msg-gate-image")).toBeUndefined();
});

test("an admitted image gate clears its pending marker", async () => {
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	valueHelp = 0.9;
	let releaseGate!: () => void;
	let markGateStarted!: () => void;
	valueGate = new Promise<void>((resolve) => {
		releaseGate = resolve;
	});
	const started = new Promise<void>((resolve) => {
		markGateStarted = resolve;
	});
	valueGateStarted = markGateStarted;
	const room = await openChannel(ANSWER);
	const pending = room.start("look at this screenshot", { authorId: "human-1" }, "msg-gate-image-admit", images);
	await bounded(started);
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-image-admit", "discord/channel/chan-1")).toBe(true);
	releaseGate();
	valueGate = undefined;
	expect((await room.response(pending)).result).toMatchObject({ engaged: true, turnId: expect.any(String) });
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-image-admit", "discord/channel/chan-1")).toBe(false);
	expect(room.database.inbox.chatDeclinedReceipt("discord", "msg-gate-image-admit")).toBeUndefined();
	expect(room.database.inbox.admissionMessage("msg-gate-image-admit")).toBeDefined();
});

test("an unresolved pending image gate cannot promote the message on replay", async () => {
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	valueHelp = 0.9;
	const room = await openChannel(ANSWER);
	room.database.transaction((tx) => {
		room.database.inbox.contextRecord(tx, {
			messageId: "msg-gate-crash",
			originKey: "discord/channel/chan-1",
			authorId: "human-1",
			body: "look at this screenshot",
		});
		room.database.inbox.recordChatGatePending("discord", "msg-gate-crash", "discord/channel/chan-1");
	});
	const replay = room.start("look at this screenshot", { authorId: "human-1" }, "msg-gate-crash", images);
	expect((await room.response(replay)).result).toEqual({ turnId: null, engaged: false });
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-crash", "discord/channel/chan-1")).toBe(false);
	expect(room.database.inbox.chatDeclinedReceipt("discord", "msg-gate-crash")).toBe("discord/channel/chan-1");
	expect(messages(room.frames)).toEqual([]);
	expect(room.database.inbox.admissionMessage("msg-gate-crash")).toBeUndefined();
});

for (const withImage of [false, true])
	test(`a retry after a failed admission still opens its turn (${withImage ? "image" : "text"})`, async () => {
		const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
		const room = await openChannel(ANSWER);
		const inbox = room.database.inbox;
		const admissionMessage = inbox.admissionMessage.bind(inbox);
		let failures = 0;
		inbox.admissionMessage = () => {
			failures++;
			throw new Error("injected admission failure");
		};
		const attached = withImage ? images : undefined;
		const failed = room.start("look at this", { authorId: "human-1" }, "msg-retry", attached);
		for (let attempt = 0; attempt < 400 && !room.frames.some((frame) => frame.id === failed); attempt++)
			await Bun.sleep(5);
		expect(room.frames.find((frame) => frame.id === failed)).toMatchObject({ type: "error" });
		expect(failures).toBe(1);
		inbox.admissionMessage = admissionMessage;
		const retry = room.start("look at this", { authorId: "human-1" }, "msg-retry", attached);
		expect((await room.response(retry)).result).toMatchObject({ engaged: true, turnId: expect.any(String) });
		expect(inbox.chatDeclinedReceipt("discord", "msg-retry")).toBeUndefined();
	});

test("a duplicate request during a live image gate does not decline the message", async () => {
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	let releaseGate!: () => void;
	let markGateStarted!: () => void;
	valueGate = new Promise<void>((resolve) => {
		releaseGate = resolve;
	});
	const started = new Promise<void>((resolve) => {
		markGateStarted = resolve;
	});
	valueGateStarted = markGateStarted;
	const room = await openChannel(ANSWER);
	const engagement = { authorId: "human-1" };
	const first = room.start("look at this", engagement, "msg-gate-twin", images);
	await bounded(started);
	const preflight = await room.request("chat.preflight", {
		origin: { platform: "discord", kind: "channel", conversationId: "chan-1" },
		messageId: "msg-gate-twin",
		engagement: { mentioned: false, group: true, authorId: "human-1" },
	});
	expect(preflight).toMatchObject({ result: { engaged: true } });
	const second = room.start("look at this", engagement, "msg-gate-twin", images);
	await Bun.sleep(50);
	releaseGate();
	valueGate = undefined;
	expect((await room.response(first)).result).toMatchObject({ engaged: true });
	expect((await room.response(second)).result).toMatchObject({ engaged: true });
	expect(room.database.inbox.chatDeclinedReceipt("discord", "msg-gate-twin")).toBeUndefined();
	expect(room.database.inbox.chatGatePending("discord", "msg-gate-twin", "discord/channel/chan-1")).toBe(false);
	expect(room.database.inbox.admissionMessage("msg-gate-twin")).toBeDefined();
});
