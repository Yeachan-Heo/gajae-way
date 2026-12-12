import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { SecretGuard } from "../src/guard/secret-guard";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { wire } from "./fixtures/work-lane-server";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

let server: GatewayServer | undefined;
let home = "";
afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
});

test("answer RPC uses guarded ordinary delivery, exact Slack request thread, atomic confirmation and dedup", async () => {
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
	const origin = { platform: "slack", kind: "channel", conversationId: "C-requester" } as const;
	const key = originKey(origin);
	const requestId = "C-requester:1730000000.000001";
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
	const client = await wire(config.socketPath);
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
		const params = {
			action: "resolve",
			requestIds: [requestId],
			text: `Recommendation with ${secret}`,
			callerSessionId,
		};
		const answer = await client.request("work.answers", params);
		expect(answer.error).toBeUndefined();
		const id = answer.result.answers[0].deliveryId;
		const output = client.frames.find((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id);
		expect(output).toBeDefined();
		expect(output.payload.text).not.toContain(secret);
		expect(output.payload.origin).toMatchObject({
			platform: "slack",
			kind: "thread",
			conversationId: requestId,
			parentId: "C-requester",
		});
		expect(db.answers.get(requestId)?.state).toBe("open");
		await client.request("delivery.confirm", { deliveryId: id });
		expect(db.answers.get(requestId)?.state).toBe("delivered");
		await client.request("work.answers", params);
		expect(
			client.frames.filter((frame) => frame.event === "chat.message" && frame.payload.deliveryId === id),
		).toHaveLength(1);
		expect(db.outbox.rows()).toHaveLength(1);
		const spoof = await client.request("chat.send", { origin, messageId: "requester-answer/spoof/1", text: "spoof" });
		expect(spoof.error?.code).toBe("invalid_params");
	} finally {
		client.close();
	}
}, 30_000);
