import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AgyClient } from "../src/orchestrator/agy-client";
import { AgySessionPort } from "../src/orchestrator/agy-session-port";
import type { SpawnFn } from "../src/orchestrator/broker";
import { PersonaSessionManager } from "../src/orchestrator/persona-session";
import { Store } from "../src/store";

function simpleProc(exitCode: number, stdoutText: string) {
	return {
		pid: 5555,
		stdout: new ReadableStream<Uint8Array>({
			start(c) {
				if (stdoutText) c.enqueue(new TextEncoder().encode(stdoutText));
				c.close();
			},
		}),
		stderr: new ReadableStream<Uint8Array>({
			start(c) {
				c.close();
			},
		}),
		stdin: undefined,
		exited: Promise.resolve(exitCode),
		kill() {},
	};
}

const ORIGIN = { platform: "loopback", kind: "loopback", conversationId: "persona" } as const;
const KEY = "loopback/loopback/persona";

describe("agy submission retry", () => {
	for (const transport of ["per-turn", "persistent"] as const) {
		test(`pre-child spawn failures use the bounded submission retry path (${transport})`, async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-agy-retry-${transport}-`));
			const workspace = join(home, "workspace");
			await mkdir(workspace, { recursive: true });
			let spawnAttempts = 0;
			const spawn = ((cmd: readonly string[]) => {
				if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
				if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
				spawnAttempts += 1;
				throw new Error("spawn agy ENOENT");
			}) as unknown as SpawnFn;
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				serverMode: "attached",
				spawn,
			});
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			const store = await Store.open(join(home, "gateway.db"), { authority });
			let manager: PersonaSessionManager | undefined;
			try {
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "attached", transport },
					authority,
				});
				const failures: string[] = [];
				const logs: string[] = [];
				manager = new PersonaSessionManager({
					database: store,
					port,
					instanceId: "agy-retry-test",
					repo: workspace,
					submissionRetryDelayMs: 1,
					log: (line) => logs.push(line),
					onTurnStart: ({ trigger }) => ({
						text: trigger.body,
						onFailure: ({ error }) => {
							failures.push(error.message);
						},
					}),
				});
				store.transaction((tx) =>
					store.inbox.enqueue(tx, {
						messageId: "spawn-retry",
						originKey: KEY,
						originRefJson: JSON.stringify(ORIGIN),
						body: "spawn should retry",
						source: "platform",
					}),
				);
				await manager.notifyInbound(KEY);
				const deadline = Date.now() + 5_000;
				while (Date.now() < deadline && !(failures.length === 1 && manager.state(KEY) === "idle")) await Bun.sleep(5);
				expect(failures).toHaveLength(1);
				expect(manager.state(KEY)).toBe("idle");
				expect(spawnAttempts).toBe(5);
				expect(logs.filter((line) => line.startsWith("submission_retry "))).toHaveLength(4);
				const opKeys = store.core.metaKeysInRange("agy_op:", "agy_op;");
				expect(opKeys).toHaveLength(5);
				for (const key of opKeys) {
					const record = JSON.parse(store.core.metaGet(key) ?? "{}") as {
						readonly status?: string;
						readonly errorCode?: string;
						readonly errorPhase?: string;
					};
					expect(record.status).toBe("failed");
					expect(record.errorCode).toBe("agy_spawn_failed");
					expect(record.errorPhase).toBe("submission");
				}
			} finally {
				await manager?.stop();
				store.close();
				await rm(home, { recursive: true, force: true });
			}
		});
	}
});
