import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseOpsCancelInboundParams } from "@gajae-gateway/protocol";
import { GajaewayClient } from "../../sdk/src/client";

import type { GatewayConfig } from "../src/config";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

let home = "";
let server: GatewayServer | undefined;
let client: GajaewayClient | undefined;
afterEach(async () => {
	await client?.close();
	client = undefined;
	await server?.stop();
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

const RESTART_ID = "e3702be7-c592-40f9-b15c-dfda94398615";

async function startServer(withDrain: boolean) {
	home = await mkdtemp(join(tmpdir(), "gajaeway-cancel-inbound-"));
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
	const port = sessionPortFromResponder({
		bind: (key, epoch) => `session-${key}-${epoch}`,
		respond: async () => "unused",
	});
	const initial = await Store.open(config.dbPath);
	attachTestBrokerOwnership(initial, port, join(home, "agent"));
	initial.close();

	const database = await Store.open(config.dbPath);
	const enqueue = (id: string, engagement: Record<string, unknown>) => {
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: id,
				originKey: "discord:dm:owner",
				originRefJson: '{"platform":"discord","kind":"dm","conversationId":"owner"}',
				body: `ping ${id}`,
				receivedAt: new Date().toISOString(),
				engagementJson: JSON.stringify(engagement),
			}),
		);
	};
	const PING = { mentioned: true, explicitMention: true, authorId: "1423547893301776387" } as const;
	for (const id of ["a1", "a2", "a3"]) enqueue(id, { ...PING });
	enqueue("b1", { ...PING, authorId: "someone-else" });
	enqueue("c1", { mentioned: false, authorId: "other-person" });

	if (withDrain) {
		// A persisted indeterminate restart receipt makes the gateway restore the
		// drain under this id on boot, exactly like the stuck Mac runtime.
		await writeFile(
			join(home, "restart-stack.json"),
			JSON.stringify({ id: RESTART_ID, state: "indeterminate", drainPrepared: true }),
			{ mode: 0o600 },
		);
	}

	attachTestBrokerOwnership(database, port, join(home, "agent"));
	server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath);
	return { client, database };
}

test("parse rejects empty, duplicate, malformed and unknown params", () => {
	expect(() => parseOpsCancelInboundParams(undefined)).toThrow();
	expect(() => parseOpsCancelInboundParams({ restartId: "ok", messageIds: [] })).toThrow();
	expect(() => parseOpsCancelInboundParams({ restartId: "ok", messageIds: ["x", "x"] })).toThrow();
	expect(() => parseOpsCancelInboundParams({ restartId: "ok", messageIds: ["a b"] })).toThrow();
	expect(() => parseOpsCancelInboundParams({ restartId: "bad id!", messageIds: ["x"] })).toThrow();
	expect(() => parseOpsCancelInboundParams({ restartId: "ok", messageIds: ["x"], extra: 1 })).toThrow();
});

test("cancels only the selected unbound pending rows while the drain is held", async () => {
	const { client } = await startServer(true);
	const ids = ["a1", "a2", "a3"];
	const raw = new Database(join(home, "gateway.db"), { readonly: true });
	try {
		const rows = () =>
			raw
				.query("SELECT message_id, state, terminal_delivery_id FROM inbound_messages ORDER BY message_id")
				.all() as Array<{
				message_id: string;
				state: string;
				terminal_delivery_id: string | null;
			}>;
		const result = await client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ids });
		expect(result.restartId).toBe(RESTART_ID);
		expect(result.cancelledMessageIds).toEqual(ids);
		const cancelled = rows();
		for (const row of cancelled) {
			if (ids.includes(row.message_id)) {
				expect(row.state).toBe("done");
				if (row.terminal_delivery_id === null) throw new Error("cancelled row has no receipt");
				expect(JSON.parse(row.terminal_delivery_id)).toMatchObject({
					none: "operator_cancelled",
					restartId: RESTART_ID,
				});
			} else {
				expect(row).toMatchObject({ state: "pending", terminal_delivery_id: null });
			}
		}
		const replay = await client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ids });
		expect(replay.cancelledMessageIds).toEqual(ids);
		expect(rows()).toEqual(cancelled);
	} finally {
		raw.close();
	}
});

test("an invalid selection rolls back every requested cancellation", async () => {
	const { client } = await startServer(true);
	await expect(client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ["a1", "missing"] })).rejects.toMatchObject(
		{
			code: "verb_failed",
		},
	);
	const raw = new Database(join(home, "gateway.db"), { readonly: true });
	try {
		expect(
			raw.query("SELECT state, terminal_delivery_id FROM inbound_messages WHERE message_id = ?").get("a1"),
		).toEqual({
			state: "pending",
			terminal_delivery_id: null,
		});
	} finally {
		raw.close();
	}
});

for (const messageIds of [
	["external-pending", "loopback-pending"],
	["loopback-pending", "external-pending"],
]) {
	test(`mixed external and loopback selection is rejected atomically: ${messageIds.join(", ")}`, async () => {
		const { client, database } = await startServer(true);
		for (const [messageId, origin] of [
			["external-pending", { platform: "discord", kind: "dm", conversationId: "external" }],
			["loopback-pending", { platform: "loopback", kind: "loopback", conversationId: "local" }],
		] as const) {
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId,
					originKey: `${origin.platform}/${origin.kind}/${origin.conversationId}`,
					originRefJson: JSON.stringify(origin),
					body: `body ${messageId}`,
					receivedAt: new Date().toISOString(),
				}),
			);
		}
		const raw = new Database(join(home, "gateway.db"), { readonly: true });
		try {
			const rows = () =>
				raw
					.query(
						"SELECT message_id, state, terminal_delivery_id FROM inbound_messages WHERE message_id IN ('external-pending', 'loopback-pending') ORDER BY message_id",
					)
					.all();
			const before = rows();
			expect(before).toEqual([
				{ message_id: "external-pending", state: "pending", terminal_delivery_id: null },
				{ message_id: "loopback-pending", state: "pending", terminal_delivery_id: null },
			]);
			await expect(client.opsCancelInbound({ restartId: RESTART_ID, messageIds })).rejects.toMatchObject({
				code: "verb_failed",
			});
			expect(rows()).toEqual(before);
			expect(
				(await client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ["external-pending"] }))
					.cancelledMessageIds,
			).toEqual(["external-pending"]);
		} finally {
			raw.close();
		}
	});
}

for (const consumed of [false, true]) {
	test(`cancellation suppresses selected ${consumed ? "consumed" : "unread"} context without suppressing unrelated context`, async () => {
		const { client, database } = await startServer(true);
		const originKey = "discord:dm:owner";
		const now = new Date();
		const bodies = [
			["a1", "selected request must not reach the model"],
			["b1", "unrelated pending request"],
			["history-only", "unrelated consumed history"],
		] as const;
		for (const [index, [messageId, body]] of bodies.entries()) {
			database.transaction((tx) =>
				database.inbox.contextRecord(tx, {
					messageId,
					originKey,
					authorId: "owner",
					authorName: "Owner",
					body,
					receivedAt: new Date(now.getTime() - 3_000 + index * 1_000).toISOString(),
				}),
			);
		}
		database.transaction((tx) =>
			database.inbox.contextCommitWindow(tx, originKey, consumed ? ["a1", "history-only"] : ["history-only"], 0),
		);
		const since = new Date(now.getTime() - 60_000).toISOString();
		expect(database.inbox.recentContext(originKey, 20, since).map((row) => row.body)).toEqual(
			bodies.map(([, body]) => body),
		);
		const before = database.transaction((tx) => database.inbox.contextWindow(tx, originKey, "next-trigger", now));
		expect(before.rows.map((row) => row.message_id)).toEqual(consumed ? ["b1"] : ["a1", "b1"]);

		await client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ["a1"] });
		// Adapter replay must not recreate the removed prompt projection.
		database.transaction((tx) =>
			database.inbox.contextRecord(tx, {
				messageId: "a1",
				originKey,
				body: bodies[0][1],
			}),
		);

		const window = database.transaction((tx) => database.inbox.contextWindow(tx, originKey, "next-trigger", now));
		expect(window.rows.map((row) => ({ id: row.message_id, body: row.body }))).toEqual([
			{ id: "b1", body: bodies[1][1] },
		]);
		expect(window.selectedMessageIds).toEqual(["b1"]);
		expect(database.inbox.recentContext(originKey, 20, since).map((row) => ({ id: row.id, body: row.body }))).toEqual([
			{ id: "b1", body: bodies[1][1] },
			{ id: "history-only", body: bodies[2][1] },
		]);
	});
}

test("another trigger's persisted prompt claim blocks the entire cancellation", async () => {
	const { client, database } = await startServer(true);
	database.transaction((tx) => {
		database.inbox.bindTurn(tx, {
			messageId: "b1",
			originKey: "discord:dm:owner",
			epoch: 0,
			opRef: "captured",
			sessionId: "session",
		});
		expect(database.inbox.markSendAttempted(tx, "captured", ["a1"])).toBe(true);
	});
	await expect(client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ["a2", "a1"] })).rejects.toMatchObject({
		code: "verb_failed",
	});
	const raw = new Database(join(home, "gateway.db"), { readonly: true });
	try {
		expect(
			raw.query("SELECT count(*) AS n FROM inbound_messages WHERE message_id IN ('a1','a2') AND state='pending'").get(),
		).toEqual({ n: 2 });
	} finally {
		raw.close();
	}
});

test("aged cancellations remain replayable until the receipt retention period expires", async () => {
	const { client, database } = await startServer(true);
	database.transaction((tx) =>
		database.inbox.enqueue(tx, {
			messageId: "old-pending",
			originKey: "discord:dm:owner",
			originRefJson: '{"platform":"discord","kind":"dm","conversationId":"owner"}',
			body: "old pending request",
			receivedAt: "2000-01-01T00:00:00.000Z",
		}),
	);
	const params = { restartId: RESTART_ID, messageIds: ["old-pending"] };
	await client.opsCancelInbound(params);
	// Schema 54 fences older gateways: they reject it at startup before their
	// received_at sweep or adapter context replay can reinterpret the receipt.
	expect(database.schemaVersion).toBeGreaterThan(51);
	database.sweep();
	expect(database.inbox.messageExists("old-pending")).toBe(true);
	expect((await client.opsCancelInbound(params)).cancelledMessageIds).toEqual(params.messageIds);
	database.sweep(new Date(Date.now() + 31 * 24 * 60 * 60 * 1000));
	expect(database.inbox.messageExists("old-pending")).toBe(false);
});

test("rejects when the matching restart drain is not held", async () => {
	const { client } = await startServer(false);
	await expect(client.opsCancelInbound({ restartId: RESTART_ID, messageIds: ["a1"] })).rejects.toMatchObject({
		code: "verb_failed",
	});
});
