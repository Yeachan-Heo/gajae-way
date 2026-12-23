import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { SecretGuard } from "../src/guard/secret-guard";
import { activeSessionPrincipalTokens, sessionPrincipalToken } from "../src/orchestrator/session-principal";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { eventually, wire } from "./fixtures/work-lane-server";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

let server: GatewayServer | undefined;
let home = "";
afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
});

async function adapter(
	socketPath: string,
	platform: "slack" | "discord",
	options: { readonly diagnosticNameOnly?: boolean; readonly deferHello?: boolean } = {},
) {
	const frames: any[] = [];
	let buffered = "";
	let nextId = 0;
	const pending = new Map<string, (frame: any) => void>();
	let resolveClosed: () => void = () => {};
	const closed = new Promise<void>((resolve) => {
		resolveClosed = resolve;
	});
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			close() {
				resolveClosed();
			},
			data(_socket, data) {
				buffered += Buffer.from(data).toString("utf8");
				let end = buffered.indexOf("\n");
				while (end >= 0) {
					const line = buffered.slice(0, end);
					buffered = buffered.slice(end + 1);
					if (line) {
						const frame = JSON.parse(line);
						frames.push(frame);
						if ((frame.type === "response" || frame.type === "error") && typeof frame.id === "string") {
							const resolve = pending.get(frame.id);
							if (resolve) {
								pending.delete(frame.id);
								resolve(frame);
							}
						}
					}
					end = buffered.indexOf("\n");
				}
			},
		},
	});
	const negotiate = async () => {
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "hello",
				payload: {
					supportedVersions: ["0.1"],
					clientInfo: { name: `adapter-${platform}` },
					...(options.diagnosticNameOnly ? {} : { adapter: { platform } }),
				},
			})}\n`,
		);
		await eventually(() => frames.some((frame) => frame.type === "negotiated"), Boolean, "adapter negotiation");
	};
	if (!options.deferHello) await negotiate();
	async function request(verb: string, params?: unknown): Promise<any> {
		const id = `adapter-request-${++nextId}`;
		const response = new Promise<any>((resolve) => {
			const timer = setTimeout(() => {
				pending.delete(id);
				resolve({ type: "timeout" });
			}, 5_000);
			pending.set(id, (frame) => {
				clearTimeout(timer);
				resolve(frame);
			});
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "request", id, verb, params })}\n`);
		return await response;
	}
	return { frames, request, negotiate, close: () => socket.end(), closed };
}

async function answerServerFixture(
	options: {
		readonly deliverySweepIntervalMs?: number;
		readonly ownerTarget?: GatewayConfig["ownerTarget"];
	} = {},
) {
	home = await mkdtemp(join(tmpdir(), "requester-answer-server-"));
	const workspace = join(home, "workspace");
	await mkdir(workspace);
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		...(options.ownerTarget === undefined ? {} : { ownerTarget: options.ownerTarget }),
	};
	const db = await Store.open(config.dbPath);
	const port = attachTestBrokerOwnership(
		db,
		new ScriptedSessionPort({ sessionIdForBind: () => crypto.randomUUID() }),
		join(home, "broker-agent"),
	);
	const origin = { platform: "slack", kind: "channel", conversationId: "C123456" } as const;
	const key = originKey(origin);
	const requestId = "C123456:1730000000.000001";
	const { sessionId: callerSessionId } = await port.bind({ originKey: key, epoch: 0, repo: workspace });
	db.transaction((tx) => {
		db.inbox.enqueue(tx, {
			messageId: requestId,
			originKey: key,
			originRefJson: JSON.stringify(origin),
			body: "Review and recommend",
		});
		db.inbox.bindTurn(tx, {
			messageId: requestId,
			originKey: key,
			epoch: 0,
			opRef: "original",
			sessionId: callerSessionId,
		});
		db.inbox.turnAccept(tx, "original");
		db.inbox.turnComplete(tx, "original");
	});
	const secret = "synthetic-exact-match-secret-for-answer-test";
	server = await startUnixServer({
		config,
		database: db,
		sessionPort: port,
		onStop: () => db.close(),
		...(options.deliverySweepIntervalMs === undefined
			? {}
			: { deliverySweepIntervalMs: options.deliverySweepIntervalMs }),
		secretGuard: new SecretGuard({
			files: [],
			envNames: ["TEST_KEY"],
			env: { TEST_KEY: secret },
			dynamicValues: () => activeSessionPrincipalTokens(db),
		}),
	});
	const token = sessionPrincipalToken(db, key, 0);
	return { config, db, port, workspace, origin, key, requestId, callerSessionId, secret, token };
}

for (const disconnected of [false, true]) {
	test(`answer RPC preserves guarded delivery and dedup with destination disconnected=${disconnected}`, async () => {
		const f = await answerServerFixture();
		const { config, db, workspace, origin, requestId, callerSessionId, secret, token } = f;
		const client = await wire(config.socketPath, { sessionToken: token });
		const adapters: Awaited<ReturnType<typeof adapter>>[] = [];
		try {
			let destination = disconnected ? undefined : await adapter(config.socketPath, "slack");
			if (destination) adapters.push(destination);
			const start = await client.request("work.start", {
				name: "review",
				text: "Review",
				cwd: workspace,
				requestId,
				callerSessionId,
			});
			expect(start.error).toBeUndefined();
			expect(start.result.started).toBe(true);
			const params = {
				action: "resolve",
				requestIds: [requestId],
				text: `Recommendation with ${secret}`,
				callerSessionId,
			};
			const answer = await client.request("work.answers", params);
			expect(answer.error).toBeUndefined();
			const id = answer.result.answers[0].deliveryId;
			if (disconnected) {
				expect(db.outbox.get(id)?.state).toBe("pending");
				const unrelated = await adapter(config.socketPath, "discord");
				adapters.push(unrelated);
				await client.request("gateway.status");
				expect(db.outbox.get(id)?.state).toBe("pending");
				expect(
					unrelated.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
				).toBe(false);
				destination = await adapter(config.socketPath, "slack");
				adapters.push(destination);
			}
			const output = await eventually(
				() => destination?.frames.find((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
				Boolean,
				"requester answer delivery",
			);
			expect(output).toBeDefined();
			expect(db.outbox.get(id)?.state).toBe("inflight");
			expect(client.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id)).toBe(
				false,
			);
			expect(output.payload.text).not.toContain(secret);
			expect(output.payload.origin).toMatchObject({
				platform: "slack",
				kind: "thread",
				conversationId: requestId,
				parentId: "C123456",
			});
			expect(db.answers.get(requestId)?.state).toBe("open");
			if (disconnected) {
				const inflightReconnect = await adapter(config.socketPath, "slack");
				adapters.push(inflightReconnect);
				const failed = await destination!.request("delivery.fail", {
					deliveryId: id,
					ambiguous: true,
					reason: "platform acknowledgement lost",
				});
				expect(failed.type).toBe("response");
				expect(db.outbox.get(id)?.state).toBe("failed_ambiguous");
				const ambiguousReconnect = await adapter(config.socketPath, "slack");
				adapters.push(ambiguousReconnect);
				await client.request("work.answers", params);
				await client.request("gateway.status");
				for (const reconnect of [inflightReconnect, ambiguousReconnect])
					expect(
						reconnect.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
					).toBe(false);
				expect(db.outbox.get(id)?.state).toBe("failed_ambiguous");
			}
			const confirmed = await destination!.request("delivery.confirm", { deliveryId: id });
			expect(confirmed.type).toBe("response");
			expect(db.answers.get(requestId)?.state).toBe("delivered");
			await client.request("work.answers", params);
			expect(
				destination?.frames.filter((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			).toHaveLength(1);
			expect(db.outbox.rows()).toHaveLength(1);
			const spoof = await client.request("chat.send", { origin, messageId: "requester-answer/spoof/1", text: "spoof" });
			expect(spoof.error?.code).toBe("invalid_params");
		} finally {
			for (const connection of adapters) connection.close();
			client.close();
		}
	}, 30_000);
}

test("requester answer receipt confirms after destination loss without replay", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const adapters: Array<Awaited<ReturnType<typeof adapter>>> = [];
	try {
		const destination = await adapter(config.socketPath, "slack");
		adapters.push(destination);
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		expect(start.result.started).toBe(true);
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			text: "Answer for a disconnected destination",
			callerSessionId,
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		await eventually(
			() => destination.frames.find((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			Boolean,
			"requester answer delivery",
		);
		expect(db.outbox.get(id)?.state).toBe("inflight");
		destination.close();
		await destination.closed;
		const diagnostic = await adapter(config.socketPath, "slack", { diagnosticNameOnly: true });
		adapters.push(diagnostic);
		const diagnosticConfirm = await diagnostic.request("delivery.confirm", { deliveryId: id });
		expect(diagnosticConfirm.error?.code).toBe("unauthorized");
		const replacement = await adapter(config.socketPath, "slack");
		adapters.push(replacement);
		await client.request("gateway.status");
		expect(replacement.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id)).toBe(
			false,
		);
		const confirmed = await eventually(
			() => replacement.request("delivery.confirm", { deliveryId: id }),
			(frame) => frame.type === "response",
			"reconnected adapter confirms requester answer",
		);
		expect(confirmed.result).toEqual({ settled: true });
		expect(db.outbox.get(id)?.state).toBe("confirmed");
		expect(db.answers.get(requestId)?.state).toBe("delivered");
		expect(replacement.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id)).toBe(
			false,
		);
	} finally {
		for (const connection of adapters) connection.close();
		client.close();
	}
}, 30_000);

test("requester answer RPC rejects socket peers without the authenticated session principal", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, key, requestId, callerSessionId } = f;
	const client = await wire(config.socketPath, { sessionToken: f.token });
	const unauthenticated = await wire(config.socketPath);
	const stale = await wire(config.socketPath, { sessionToken: sessionPrincipalToken(db, key, 1) });
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		expect(start.result.started).toBe(true);
		const params = { action: "list", callerSessionId };
		const legit = await client.request("work.answers", params);
		expect(legit.error).toBeUndefined();
		expect(legit.result.answers[0].requestId).toBe(requestId);
		const mismatch = await client.request("work.answers", { action: "list", callerSessionId: "other-session" });
		expect(mismatch.error?.code).toBe("unauthorized");
		for (const peer of [unauthenticated, stale]) {
			const list = await peer.request("work.answers", params);
			expect(list.error?.code).toBe("unauthorized");
			const resolve = await peer.request("work.answers", {
				action: "resolve",
				callerSessionId,
				requestIds: [requestId],
				text: "spoofed answer",
			});
			expect(resolve.error?.code).toBe("unauthorized");
			const promoted = await peer.request("work.answers", {
				action: "resolve",
				requestIds: [requestId],
				text: "spoofed answer",
			});
			expect(promoted.error?.code).toBe("unauthorized");
		}
		expect(db.outbox.rows()).toHaveLength(0);
		expect(db.answers.get(requestId)?.deliveryId).toBeNull();
	} finally {
		for (const peer of [client, unauthenticated, stale]) peer.close();
	}
}, 30_000);

test("diagnostic-only and non-recipient connections cannot divert, confirm, or fail a requester answer", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const diagnostic = await adapter(config.socketPath, "slack", { diagnosticNameOnly: true });
	const adapters: Array<Awaited<ReturnType<typeof adapter>>> = [diagnostic];
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer for the real adapter",
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		// A diagnostic client named like the adapter is not a trusted destination.
		expect(db.outbox.get(id)?.state).toBe("pending");
		expect(diagnostic.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id)).toBe(
			false,
		);
		// The explicitly declared adapter receives the pending linked answer on hello replay.
		const real = await adapter(config.socketPath, "slack");
		adapters.push(real);
		await eventually(
			() => real.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			Boolean,
			"declared adapter replay",
		);
		expect(db.outbox.get(id)?.state).toBe("inflight");
		const other = await adapter(config.socketPath, "slack");
		adapters.push(other);
		for (const spoof of [diagnostic, other]) {
			const confirm = await spoof.request("delivery.confirm", { deliveryId: id });
			expect(confirm.type).toBe("error");
			expect(confirm.error?.code).toBe("unauthorized");
			const fail = await spoof.request("delivery.fail", {
				deliveryId: id,
				ambiguous: true,
				reason: "spoofed failure",
			});
			expect(fail.type).toBe("error");
			expect(fail.error?.code).toBe("unauthorized");
		}
		const sessionConfirm = await client.request("delivery.confirm", { deliveryId: id });
		expect(sessionConfirm.error?.code).toBe("unauthorized");
		expect(db.outbox.get(id)?.state).toBe("inflight");
		expect(db.answers.get(requestId)?.state).toBe("open");
		const confirmed = await real.request("delivery.confirm", { deliveryId: id });
		expect(confirmed.type).toBe("response");
		expect(db.outbox.get(id)?.state).toBe("confirmed");
		expect(db.answers.get(requestId)?.state).toBe("delivered");
	} finally {
		for (const connection of adapters) connection.close();
		client.close();
	}
}, 30_000);

test("requester answer delivery redacts an echoed session-principal bearer", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const destination = await adapter(config.socketPath, "slack");
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: `echoing ${token} in chat`,
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		const output = await eventually(
			() => destination.frames.find((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			Boolean,
			"requester answer delivery with token echo",
		);
		expect(output.payload.text).toBe("echoing [REDACTED:known_secret] in chat");
		expect(output.payload.text).not.toContain(token);
		expect(JSON.stringify(destination.frames)).not.toContain(token);
		expect(db.outbox.get(id)?.state).toBe("inflight");
	} finally {
		destination.close();
		client.close();
	}
}, 30_000);

test("a confirmed normal reply supersedes a pending unattempted requester-answer delivery", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, key, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		// No matching adapter is connected: the linked answer stays queued, which is the only
		// state that proves no adapter could have posted it.
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer that was never handed off",
		});
		expect(answer.error).toBeUndefined();
		const queuedId = answer.result.answers[0].deliveryId;
		expect(db.outbox.get(queuedId)?.state).toBe("pending");
		const terminalId = "gw-t-confirmed";
		const threadOrigin = {
			platform: "slack" as const,
			kind: "thread" as const,
			conversationId: requestId,
			parentId: "C123456",
		};
		db.transaction((tx) => {
			db.outbox.enqueue(tx, {
				deliveryId: terminalId,
				turnId: terminalId,
				originKey: originKey(threadOrigin),
				coordinatorOriginKey: key,
				payloadJson: JSON.stringify({
					origin: threadOrigin,
					text: "Answer that was never handed off",
					turnId: terminalId,
					deliveryId: terminalId,
				}),
			});
			db.outbox.confirm(tx, terminalId);
		});
		const resolved = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			deliveryId: terminalId,
			callerSessionId,
		});
		expect(resolved.error).toBeUndefined();
		expect(db.answers.get(requestId)).toMatchObject({ state: "delivered", deliveryId: terminalId });
		expect(db.outbox.get(queuedId)?.state).toBe("expired");
	} finally {
		client.close();
	}
}, 30_000);

test("a confirmed normal reply does not supersede a handed-off requester-answer delivery", async () => {
	const f = await answerServerFixture();
	const { config, db, workspace, key, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const destination = await adapter(config.socketPath, "slack");
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer handed to the adapter",
		});
		expect(answer.error).toBeUndefined();
		const inflightId = answer.result.answers[0].deliveryId;
		await eventually(
			() =>
				destination.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === inflightId),
			Boolean,
			"requester answer dispatch",
		);
		expect(db.outbox.get(inflightId)).toMatchObject({ state: "inflight", attempts: 0 });
		const terminalId = "gw-t-confirmed";
		const threadOrigin = {
			platform: "slack" as const,
			kind: "thread" as const,
			conversationId: requestId,
			parentId: "C123456",
		};
		db.transaction((tx) => {
			db.outbox.enqueue(tx, {
				deliveryId: terminalId,
				turnId: terminalId,
				originKey: originKey(threadOrigin),
				coordinatorOriginKey: key,
				payloadJson: JSON.stringify({
					origin: threadOrigin,
					text: "Answer handed to the adapter",
					turnId: terminalId,
					deliveryId: terminalId,
				}),
			});
			db.outbox.confirm(tx, terminalId);
		});
		const resolved = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			deliveryId: terminalId,
			callerSessionId,
		});
		expect(resolved.error?.code).toBe("invalid_params");
		expect(resolved.error?.message).toContain("already has a correlated delivery");
		expect(db.outbox.get(inflightId)?.state).toBe("inflight");
		expect(db.answers.get(requestId)).toMatchObject({ state: "open", deliveryId: inflightId });
	} finally {
		destination.close();
		client.close();
	}
}, 30_000);

test("requester answer dispatch prefers the newest matching adapter connection", async () => {
	const f = await answerServerFixture();
	const { config, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const stale = await adapter(config.socketPath, "slack");
	const live = await adapter(config.socketPath, "slack");
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer for the live adapter",
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		await eventually(
			() => live.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			Boolean,
			"newest adapter requester answer dispatch",
		);
		expect(stale.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id)).toBe(false);
	} finally {
		stale.close();
		live.close();
		client.close();
	}
}, 30_000);

test("requester answer dispatch prefers negotiation order over socket-open order", async () => {
	const f = await answerServerFixture();
	const { config, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	// A opens first but negotiates last; B negotiates in between. The answer must
	// follow hello order, not connection insertion order.
	const openedFirst = await adapter(config.socketPath, "slack", { deferHello: true });
	await Bun.sleep(10);
	const negotiatedFirst = await adapter(config.socketPath, "slack");
	await openedFirst.negotiate();
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer for the last negotiated adapter",
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		await eventually(
			() => openedFirst.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
			Boolean,
			"latest negotiated adapter requester answer dispatch",
		);
		expect(
			negotiatedFirst.frames.some((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
		).toBe(false);
	} finally {
		openedFirst.close();
		negotiatedFirst.close();
		client.close();
	}
}, 30_000);

test("ACK-timeout expiry owner notice asks to verify receipt before redelivery", async () => {
	const ownerTarget = {
		origin: { platform: "discord" as const, kind: "dm" as const, conversationId: "owner", peerId: "owner" },
	};
	const f = await answerServerFixture({ deliverySweepIntervalMs: 20, ownerTarget });
	const { config, db, workspace, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const destination = await adapter(config.socketPath, "slack");
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const answer = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			callerSessionId,
			text: "Answer handed to the adapter",
		});
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId as string;
		await eventually(
			() =>
				destination.frames.some(
					(frame) => frame.event === "chat.message" && frame.payload.deliveryId === id,
				),
			Boolean,
			"requester answer dispatch",
		);
		expect(db.outbox.get(id)).toMatchObject({ state: "inflight", attempts: 0 });
		const raw = new Database(config.dbPath);
		try {
			raw
				.query("UPDATE deliveries SET updated_at = ? WHERE delivery_id = ?")
				.run(new Date(Date.now() - 120_000).toISOString(), id);
		} finally {
			raw.close();
		}
		const notice = await eventually(
			() => db.outbox.rows().find((row) => row.delivery_id.startsWith("gw-x-")),
			Boolean,
			"ACK-timeout owner notice",
		);
		if (!notice) throw new Error("missing ACK-timeout owner notice");
		const payload = JSON.parse(notice.payload_json) as { text: string };
		expect(payload.text).toContain("ACK timeout");
		expect(payload.text).toContain("may already be visible");
		expect(payload.text.toLowerCase()).toContain("verify receipt before redelivery");
		expect(payload.text).not.toContain("실패");
	} finally {
		destination.close();
		client.close();
	}
}, 30_000);

test("a late-linked ordinary coordinator delivery accepts an adapter failure receipt", async () => {
	const f = await answerServerFixture({ deliverySweepIntervalMs: 20 });
	const { config, db, workspace, origin, key, requestId, callerSessionId, token } = f;
	const client = await wire(config.socketPath, { sessionToken: token });
	const destination = await adapter(config.socketPath, "slack");
	try {
		const start = await client.request("work.start", {
			name: "review",
			text: "Review",
			cwd: workspace,
			requestId,
			callerSessionId,
		});
		expect(start.error).toBeUndefined();
		const deliveryId = "ordinary-coordinator-delivery";
		const threadOrigin = {
			platform: "slack" as const,
			kind: "thread" as const,
			conversationId: requestId,
			parentId: origin.conversationId,
		};
		db.transaction((tx) =>
			db.outbox.enqueue(tx, {
				deliveryId,
				turnId: deliveryId,
				originKey: originKey(threadOrigin),
				coordinatorOriginKey: key,
				payloadJson: JSON.stringify({
					origin: threadOrigin,
					text: "Ordinary coordinator reply",
					turnId: deliveryId,
					deliveryId,
				}),
			}),
		);
		await eventually(
			() =>
				destination.frames.find((frame) => frame.event === "chat.message" && frame.payload.deliveryId === deliveryId),
			Boolean,
			"ordinary coordinator delivery broadcast",
		);
		expect(db.outbox.get(deliveryId)?.state).toBe("inflight");
		const correlated = await client.request("work.answers", {
			action: "resolve",
			requestIds: [requestId],
			deliveryId,
			callerSessionId,
		});
		expect(correlated.error).toBeUndefined();
		expect(db.answers.get(requestId)?.deliveryId).toBe(deliveryId);
		const failed = await destination.request("delivery.fail", {
			deliveryId,
			ambiguous: true,
			reason: "late-linked coordinator post failed",
		});
		expect(failed.type).toBe("response");
		expect(failed.result).toEqual({ recorded: true });
		expect(db.outbox.get(deliveryId)?.state).toBe("failed_ambiguous");
	} finally {
		destination.close();
		client.close();
	}
}, 30_000);
