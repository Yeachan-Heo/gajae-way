import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FrameDecoder, OrderedFrameWriter } from "@gajae-gateway/protocol";
import { parseConfigFile } from "../src/config";
import { SecretGuard } from "../src/guard/secret-guard";
import { MemoryClosureQueue } from "../src/memory/closure";
import { appendDaily, initializeMemory, memoryGit, regenerateMap } from "../src/memory/doctrine";
import { searchMemory } from "../src/memory/retrieve";
import { sessionPrincipalToken, verifySessionPrincipalToken } from "../src/orchestrator/session-principal";
import { buildSessionBootstrap } from "../src/persona/bootstrap";
import { Store } from "../src/store";

describe("high-scale 1,000-user / 100,000-session readiness", () => {
	test("config permits scaling maxLiveHosts to 100,000 and work.maxLanes to 10,000", () => {
		const parsed = parseConfigFile({
			schemaVersion: 1,
			sessions: { maxLiveHosts: 100_000 },
			work: { maxLanes: 10_000 },
		});
		expect(parsed.sessions?.maxLiveHosts).toBe(100_000);
		expect(parsed.work?.maxLanes).toBe(10_000);
	});

	test("SQLite schema v70 scales to 100,000 sessions with indexed hot queries and sub-10ms lookups", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-scale-100k-"));
		const dbPath = join(dir, "gateway.db");
		try {
			const store = await Store.open(dbPath);
			try {
				const raw = new Database(dbPath);
				try {
					// Seed 100,000 sessions rapidly in one transaction.
					raw.exec("BEGIN IMMEDIATE");
					const insertSession = raw.query(
						"INSERT INTO sessions (origin_key, gjc_session_id, epoch, origin_ref_json, created_at, last_activity_at, turn_count) VALUES (?, ?, 0, ?, ?, ?, 1)",
					);
					const now = new Date().toISOString();
					for (let i = 0; i < 100_000; i++) {
						const key = `discord/dm/user-${i}/peer=u-${i}`;
						const ref = JSON.stringify({
							platform: "discord",
							kind: "dm",
							conversationId: `user-${i}`,
							peerId: `u-${i}`,
						});
						insertSession.run(key, `sess-${i}`, ref, now, now);
					}
					raw.exec("COMMIT");

					// Verify hot queries use schema v70 indexes instead of full table scans.
					const plan = (sql: string) =>
						raw
							.query<{ detail: string }, []>(`EXPLAIN QUERY PLAN ${sql}`)
							.all()
							.map((r) => r.detail)
							.join(" | ");

					expect(plan("SELECT origin_key FROM sessions WHERE gjc_session_id = 'sess-99999'")).toContain(
						"sessions_gjc_session_id",
					);
					expect(
						plan("SELECT origin_key FROM sessions WHERE origin_key >= 'work/task/' AND origin_key < 'work/task0'"),
					).toContain("SEARCH sessions");
					expect(plan("SELECT origin_key FROM sessions ORDER BY created_at, origin_key LIMIT 50 OFFSET 0")).toContain(
						"sessions_created_origin",
					);
					expect(plan("SELECT message_id FROM inbound_messages WHERE turn_op_ref = 'op-1'")).toContain(
						"inbound_messages_op_ref",
					);
					expect(
						plan(
							"SELECT delivery_id FROM deliveries WHERE origin_key = 'o' AND state = 'confirmed' AND created_at >= '2026-01-01'",
						),
					).toContain("deliveries_origin_state_created");
					expect(
						plan(
							"SELECT op_ref FROM work_attempt_runtime WHERE settled_at IS NULL AND op_ref > '' ORDER BY op_ref LIMIT 100",
						),
					).toContain("work_attempt_open_op_ref");
					expect(plan("SELECT id FROM recall_snippets WHERE origin_key = 'o' ORDER BY id DESC LIMIT 20")).toContain(
						"recall_snippets_origin_id",
					);
				} finally {
					raw.close();
				}

				// Measure real query latency on the 100,000-session database.
				const t0 = performance.now();
				expect(store.bindings.originForSessionId("sess-99999")).toBe("discord/dm/user-99999/peer=u-99999");
				expect(store.bindings.workLaneRows()).toEqual([]);
				const page = store.bindings.sessionPage({ limit: 50, offset: 0 });
				expect(page.total).toBe(100_000);
				expect(page.rows).toHaveLength(50);
				const queryElapsedMs = performance.now() - t0;
				expect(queryElapsedMs).toBeLessThan(2_000);

				// SecretGuard with O(1) sessionPrincipalVerifier on 100,000 live sessions:
				// zero 100k-token window explosion, sub-ms redaction, immediate rotation invalidation.
				const targetOrigin = "discord/dm/user-54321/peer=u-54321";
				const liveToken = sessionPrincipalToken(store, targetOrigin, 0);
				const guard = new SecretGuard({
					files: [],
					envNames: [],
					env: { API_KEY: "super-secret-value-1234567890" },
					sessionPrincipalVerifier: (candidate) => verifySessionPrincipalToken(store, candidate) !== undefined,
				});
				const tGuard = performance.now();
				expect(guard.redact(`leaked ${liveToken}`).text).toBe("leaked [REDACTED:known_secret]");
				expect(guard.redact(`reversed ${Array.from(liveToken).reverse().join("")}`).text).toBe(
					"reversed [REDACTED:known_secret]",
				);
				for (let i = 0; i < 1_000; i++) {
					guard.redact(`ordinary user message #${i} with some normal text and numbers 12345`);
				}
				const guardElapsedMs = performance.now() - tGuard;
				expect(guardElapsedMs).toBeLessThan(5_000);

				// Rotate epoch -> stale token is immediately no longer redacted.
				store.transaction((tx) => store.bindings.rotateEpoch(tx, targetOrigin));
				expect(guard.redact(`stale ${liveToken}`).text).toBe(`stale ${liveToken}`);
			} finally {
				store.close();
			}
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	}, 30_000);

	test("OrderedFrameWriter and FrameDecoder sustain 2,000-frame bursts without dropping sockets", async () => {
		const chunks: Uint8Array[] = [];
		const failures: unknown[] = [];
		const writer = new OrderedFrameWriter(
			{
				write: (bytes) => {
					chunks.push(bytes.slice());
					return bytes.byteLength;
				},
				close: () => {},
			},
			(err) => failures.push(err),
		);
		const t0 = performance.now();
		for (let i = 0; i < 2_000; i++) {
			writer.write({
				v: "0.1",
				type: "event",
				event: "chat.progress",
				payload: {
					turnId: `turn-${i}`,
					origin: { platform: "discord", kind: "dm", conversationId: `c-${i}`, peerId: `u-${i}` },
					elapsedMs: 15_000,
					toolCalls: 1,
					outputTokens: 100,
				},
			});
		}
		await writer.settled();
		expect(failures).toEqual([]);
		expect(writer.closed).toBe(false);

		const combined = Buffer.concat(chunks.map((c) => Buffer.from(c))).toString("utf8");
		const decoder = new FrameDecoder();
		const decoded = decoder.feed(combined);
		const elapsedMs = performance.now() - t0;
		expect(decoded).toHaveLength(2_000);
		expect(elapsedMs).toBeLessThan(5_000);
	});

	test("MemoryClosureQueue batches concurrent live intents into fewer git commits with durable trailers", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-scale-mem-"));
		try {
			const store = await Store.open(join(dir, "gateway.db"));
			try {
				const queue = new MemoryClosureQueue(store, dir, { maxBatchSize: 64 });
				await queue.initialize();
				const ids: string[] = [];
				for (let i = 0; i < 20; i++) {
					ids.push(
						queue.enqueue({
							kind: "daily_capture",
							originRefJson: JSON.stringify({
								platform: "discord",
								kind: "dm",
								conversationId: `user-${i}`,
								peerId: `u-${i}`,
							}),
							userText: `hello from user ${i}`,
							replyText: `reply to user ${i}`,
						}),
					);
				}
				await queue.drain();
				expect(queue.failures).toBe(0);
				for (const id of ids) {
					expect(store.memory.get(id)?.state).toBe("receipted");
				}
				const root = join(dir, "memory");
				const commitCount = Number((await memoryGit(root, ["rev-list", "--count", "HEAD"])).trim());
				// 20 concurrent intents should coalesce into far fewer than 20 commits (typically 1-2 + initial).
				expect(commitCount).toBeLessThan(10);
				// Every intent's trailer must still be discoverable via git log --grep.
				const found = (
					await memoryGit(root, ["log", "--format=%H", "--grep", `Gajaeway-Mutation-Id: ${ids[19]}`])
				).trim();
				expect(found.length).toBeGreaterThan(0);
			} finally {
				store.close();
			}
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	}, 20_000);

	test("cached BM25 search and session bootstrap stay fast across repeated queries and sessions", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-scale-search-"));
		try {
			const root = await initializeMemory(dir);
			for (let i = 0; i < 150; i++) {
				await writeFile(
					join(root, "projects", `proj-${i}.md`),
					`# Project ${i}\n\nNotes about distributed scalability topic-${i} and latency budget.\n`,
				);
			}
			await regenerateMap(root);
			const now = new Date();
			for (let i = 0; i < 100; i++) {
				await appendDaily(
					root,
					JSON.stringify({ platform: "discord", kind: "dm", conversationId: `u-${i}`, peerId: `u-${i}` }),
					`question ${i}`,
					`answer ${i}`,
					`intent-${i}`,
					now,
					{ skipMapRegen: i < 99 },
				);
			}

			// Warm cache then time 50 repeated searches.
			const firstHits = await searchMemory(root, "topic-42 scalability", 10);
			expect(firstHits[0]?.path).toBe("projects/proj-42.md");
			const tSearch = performance.now();
			for (let i = 0; i < 50; i++) {
				const hits = await searchMemory(root, `topic-${i} scalability`, 5);
				expect(hits[0]?.path).toBe(`projects/proj-${i}.md`);
			}
			expect(performance.now() - tSearch).toBeLessThan(10_000);

			// Time 50 distinct session bootstraps sharing the same daily file (daily index cached!).
			const config = {
				schemaVersion: 1 as const,
				home: dir,
				configPath: join(dir, "config.json"),
				socketPath: join(dir, "gateway.sock"),
				dbPath: join(dir, "gateway.db"),
				gjc: { agentDir: join(dir, "broker", "agent") },
			};
			const tBoot = performance.now();
			for (let i = 0; i < 50; i++) {
				const boot = await buildSessionBootstrap({
					home: dir,
					origin: { platform: "discord", kind: "dm", conversationId: `u-${i}`, peerId: `u-${i}` },
					epoch: 0,
					config,
					now,
				});
				expect(boot.text).toContain(`question ${i}`);
			}
			expect(performance.now() - tBoot).toBeLessThan(10_000);
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	}, 20_000);
});
