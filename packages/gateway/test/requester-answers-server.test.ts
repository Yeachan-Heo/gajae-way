import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { SecretGuard } from "../src/guard/secret-guard";
import { sessionPrincipalToken } from "../src/orchestrator/session-principal";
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

async function adapter(socketPath: string, platform: "slack" | "discord") {
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString("utf8");
				let end = buffered.indexOf("\n");
				while (end >= 0) {
					const line = buffered.slice(0, end);
					buffered = buffered.slice(end + 1);
					if (line) frames.push(JSON.parse(line));
					end = buffered.indexOf("\n");
				}
			},
		},
	});
	socket.write(
		`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], clientInfo: { name: `adapter-${platform}` } } })}\n`,
	);
	await eventually(() => frames.some((frame) => frame.type === "negotiated"), Boolean, "adapter negotiation");
	return { frames, close: () => socket.end() };
}

async function answerServerFixture() {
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
		secretGuard: new SecretGuard({ files: [], envNames: ["TEST_KEY"], env: { TEST_KEY: secret } }),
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
				await client.request("delivery.fail", {
					deliveryId: id,
					ambiguous: true,
					reason: "platform acknowledgement lost",
				});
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
			await client.request("delivery.confirm", { deliveryId: id });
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
