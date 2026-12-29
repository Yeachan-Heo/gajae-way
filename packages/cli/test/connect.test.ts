import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseConnectArgs, runConnect } from "../src/connect";
import { type FetchLike, SetupError } from "../src/setup";

const SLACK_BOT_TOKEN = "xoxb-connect-test-bot-token";
const SLACK_RELAY_TOKEN = "gwrelay_v1.connect-test.payload";
const RELAY_URL = "https://relay.example.com";

function json(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

function stubRelay(): { fetch: FetchLike; calls: () => number } {
	let calls = 0;
	const fetch: FetchLike = async (url) => {
		calls++;
		if (url === `${RELAY_URL}/v1/connect/sessions`) {
			return json(201, {
				sessionId: "gwsess_test",
				pollSecret: "gwpoll_test_secret_123456",
				userCode: "ABCD-EFGH",
				verificationUrl: `${RELAY_URL}/v1/oauth/slack/verify`,
			});
		}
		if (url === `${RELAY_URL}/v1/connect/sessions/gwsess_test`) {
			return json(200, {
				status: "completed",
				credentials: {
					platform: "slack",
					relayToken: SLACK_RELAY_TOKEN,
					botToken: SLACK_BOT_TOKEN,
					workspaceId: "T_ACME",
					ownerUserId: "U_OWNER",
				},
			});
		}
		throw new Error(`unexpected fetch ${url}`);
	};
	return { fetch, calls: () => calls };
}

async function withHome<T>(run: (home: string) => Promise<T>): Promise<T> {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-connect-test-"));
	const home = join(root, "home");
	try {
		await mkdir(home, { recursive: true });
		return await run(home);
	} finally {
		await rm(root, { recursive: true, force: true });
	}
}

async function allFiles(dir: string): Promise<string[]> {
	const entries = await readdir(dir, { recursive: true, withFileTypes: true }).catch(() => []);
	return entries
		.filter((entry) => entry.isFile())
		.map((entry) => join(entry.parentPath, entry.name))
		.sort();
}

function connectOptions(home: string, fetch: FetchLike) {
	return {
		home,
		fetch,
		openUrl: async () => true,
		log: () => {},
		pollIntervalMs: 1,
	};
}

describe("gajaeway connect safety", () => {
	test("rejects Discord before pairing or writing any files", async () => {
		expect(() => parseConnectArgs(["discord", "--relay-url", RELAY_URL])).toThrow(/not.*supported/);
		await withHome(async (home) => {
			let calls = 0;
			let opened = 0;
			const error = await runConnect(["discord", "--relay-url", RELAY_URL], {
				home,
				fetch: async () => {
					calls++;
					throw new Error("must not call the relay");
				},
				openUrl: async () => {
					opened++;
					return true;
				},
				log: () => {},
			}).catch((e: unknown) => e);
			expect(error).toBeInstanceOf(SetupError);
			expect((error as Error).message).toContain("gajaeway setup");
			expect(calls).toBe(0);
			expect(opened).toBe(0);
			expect(await allFiles(home)).toEqual([]);
		});
	});

	test("rejects a verification URL on an origin different from the configured relay", async () => {
		await withHome(async (home) => {
			let polls = 0;
			const error = await runConnect(
				["slack", "--relay-url", RELAY_URL],
				connectOptions(home, async (url) => {
					if (url === `${RELAY_URL}/v1/connect/sessions`) {
						return json(201, {
							sessionId: "gwsess_test",
							pollSecret: "gwpoll_test_secret_123456",
							userCode: "ABCD-EFGH",
							verificationUrl: "https://attacker.example/v1/oauth/slack/verify",
						});
					}
					polls++;
					throw new Error(`unexpected fetch ${url}`);
				}),
			).catch((e: unknown) => e);
			expect(error).toBeInstanceOf(SetupError);
			expect((error as Error).message).toContain("verificationUrl");
			expect(polls).toBe(0);
			expect(await allFiles(home)).toEqual([]);
		});
	});

	test("aborts on malformed or unreadable existing config without overwriting it", async () => {
		for (const contents of ["{ invalid json", "[]", "null"]) {
			await withHome(async (home) => {
				const configPath = join(home, "config.json");
				await writeFile(configPath, contents);
				const stub = stubRelay();
				const error = await runConnect(["slack", "--relay-url", RELAY_URL], connectOptions(home, stub.fetch)).catch(
					(e: unknown) => e,
				);
				expect(error).toBeInstanceOf(SetupError);
				expect((error as Error).message).toMatch(/not valid JSON|must contain a JSON object/);
				expect(await readFile(configPath, "utf8")).toBe(contents);
				expect(stub.calls()).toBe(0);
				expect(await allFiles(home)).toEqual([configPath]);
			});
		}

		await withHome(async (home) => {
			const configPath = join(home, "config.json");
			await mkdir(configPath);
			const stub = stubRelay();
			const error = await runConnect(["slack", "--relay-url", RELAY_URL], connectOptions(home, stub.fetch)).catch(
				(e: unknown) => e,
			);
			expect(error).toBeInstanceOf(SetupError);
			expect((error as Error).message).toContain("cannot read");
			expect(stub.calls()).toBe(0);
		});
	});

	test("aborts on malformed existing Slack adapter config without overwriting it", async () => {
		await withHome(async (home) => {
			const adapterPath = join(home, "adapter-slack.json");
			const contents = "{ broken adapter";
			await writeFile(adapterPath, contents);
			const stub = stubRelay();
			const error = await runConnect(["slack", "--relay-url", RELAY_URL], connectOptions(home, stub.fetch)).catch(
				(e: unknown) => e,
			);
			expect(error).toBeInstanceOf(SetupError);
			expect((error as Error).message).toContain("not valid JSON");
			expect(await readFile(adapterPath, "utf8")).toBe(contents);
			expect(stub.calls()).toBe(0);
			expect(await allFiles(home)).toEqual([adapterPath]);
		});
	});

	test("validates the full prospective configuration with the real parser before writing any file", async () => {
		const cases: Array<{ name: string; config: Record<string, unknown>; pattern: RegExp; engine?: string }> = [
			{
				name: "invalid preserved channel policy",
				config: { schemaVersion: 1, engine: "gjc", channels: { C1: { unknownField: true } } },
				pattern: /contains an unknown field/,
			},
			{
				name: "invalid removed config field",
				config: { schemaVersion: 1, engine: "gjc", turnTimeoutMs: 900_000 },
				pattern: /turnTimeoutMs was removed/,
			},
			{
				name: "serviceTier incompatible with agy",
				config: { schemaVersion: 1, engine: "gjc", serviceTier: "priority" },
				pattern: /serviceTier "priority"/,
				engine: "agy",
			},
			{
				name: "model selector incompatible with agy",
				config: { schemaVersion: 1, engine: "gjc", model: "openai/gpt-6-luna" },
				pattern: /model "openai\/gpt-6-luna"/,
				engine: "agy",
			},
		];
		for (const entry of cases) {
			await withHome(async (home) => {
				const configPath = join(home, "config.json");
				const original = `\t${JSON.stringify(entry.config)}\n`;
				await writeFile(configPath, original);
				const stub = stubRelay();
				const error = await runConnect(
					["slack", "--relay-url", RELAY_URL, ...(entry.engine ? ["--engine", entry.engine] : [])],
					connectOptions(home, stub.fetch),
				).catch((e: unknown) => e);
				expect(error).toBeInstanceOf(SetupError);
				expect((error as Error).message).toMatch(entry.pattern);
				expect(await readFile(configPath, "utf8")).toBe(original);
				expect(stub.calls()).toBe(0);
				expect(await allFiles(home)).toEqual([configPath]);
			});
		}
	});

	test("aborts a stalled poll request at the --timeout-ms deadline", async () => {
		await withHome(async (home) => {
			let pollAborted = false;
			const startedAt = Date.now();
			await expect(
				runConnect(["slack", "--relay-url", RELAY_URL, "--no-browser", "--timeout-ms", "1000"], {
					home,
					pollIntervalMs: 10,
					log: () => {},
					fetch: async (url, init) => {
						if (url === `${RELAY_URL}/v1/connect/sessions`) {
							return json(201, {
								sessionId: "gwsess_stall",
								pollSecret: "gwpoll_stall_secret_123456",
								userCode: "ABCD-EFGH",
								verificationUrl: `${RELAY_URL}/v1/oauth/slack/verify`,
							});
						}
						return await new Promise<Response>((_resolve, reject) => {
							init?.signal?.addEventListener("abort", () => {
								pollAborted = true;
								reject(new DOMException("Aborted", "AbortError"));
							});
						});
					},
				}),
			).rejects.toThrow("timed out waiting for slack OAuth authorization");
			expect(pollAborted).toBe(true);
			expect(Date.now() - startedAt).toBeLessThan(2_500);
		});
	}, 10_000);

	test("bounds reading a stalled poll response body by the --timeout-ms deadline", async () => {
		await withHome(async (home) => {
			let bodyAborted = false;
			const startedAt = Date.now();
			await expect(
				runConnect(["slack", "--relay-url", RELAY_URL, "--no-browser", "--timeout-ms", "1000"], {
					home,
					pollIntervalMs: 10,
					log: () => {},
					fetch: async (url, init) => {
						if (url === `${RELAY_URL}/v1/connect/sessions`) {
							return json(201, {
								sessionId: "gwsess_body_stall",
								pollSecret: "gwpoll_body_stall_secret_123456",
								userCode: "ABCD-EFGH",
								verificationUrl: `${RELAY_URL}/v1/oauth/slack/verify`,
							});
						}
						return new Response(
							new ReadableStream({
								start(controller) {
									const signal = init?.signal;
									if (!signal) return;
									const abort = () => {
										bodyAborted = true;
										controller.error(new DOMException("Aborted", "AbortError"));
									};
									if (signal.aborted) abort();
									else signal.addEventListener("abort", abort, { once: true });
								},
							}),
							{ status: 200, headers: { "content-type": "application/json" } },
						);
					},
				}),
			).rejects.toThrow("timed out waiting for slack OAuth authorization");
			expect(bodyAborted).toBe(true);
			expect(Date.now() - startedAt).toBeLessThan(2_500);
		});
	}, 10_000);

	test("a failed credential write ends the run and a new run starts a new pairing session", async () => {
		await withHome(async (home) => {
			const sessionIds = ["gwsess_first", "gwsess_second"] as const;
			const requests: Array<{ url: string; method: string; generation: number }> = [];
			let created = 0;
			const makeFetch = (): FetchLike => async (url, init) => {
				const method = init?.method ?? "GET";
				requests.push({ url: String(url), method, generation: created });
				if (String(url) === `${RELAY_URL}/v1/connect/sessions`) {
					const sessionId = sessionIds[created];
					created += 1;
					return json(201, {
						sessionId,
						pollSecret: `gwpoll_${sessionId}`,
						userCode: "ABCD-EFGH",
						verificationUrl: `${RELAY_URL}/v1/oauth/slack/verify`,
					});
				}
				const sessionId = String(url).slice(`${RELAY_URL}/v1/connect/sessions/`.length);
				return json(200, {
					status: "completed",
					credentials: {
						platform: "slack",
						relayToken: `${SLACK_RELAY_TOKEN}.${sessionId}`,
						botToken: SLACK_BOT_TOKEN,
						workspaceId: "T_ACME",
					},
				});
			};

			// Make the first credential rename fail after the relay has completed pairing.
			await mkdir(join(home, "secrets", "slack-bot-token"), { recursive: true });
			const failed = await runConnect(["slack", "--relay-url", RELAY_URL], connectOptions(home, makeFetch())).catch(
				(error: unknown) => error,
			);
			expect(failed).toBeInstanceOf(SetupError);
			expect(created).toBe(1);
			expect(requests.some((request) => request.method === "DELETE")).toBe(false);

			await rm(join(home, "secrets", "slack-bot-token"), { recursive: true, force: true });
			await runConnect(["slack", "--relay-url", RELAY_URL], connectOptions(home, makeFetch()));
			expect(created).toBe(2);
			expect(requests.filter((request) => request.method === "GET").map(({ url }) => url)).toEqual([
				`${RELAY_URL}/v1/connect/sessions/gwsess_first`,
				`${RELAY_URL}/v1/connect/sessions/gwsess_second`,
			]);
		});
	});

	test("bounds a stalled session creation request by the --timeout-ms deadline", async () => {
		await withHome(async (home) => {
			let createAborted = false;
			const startedAt = Date.now();
			await expect(
				runConnect(["slack", "--relay-url", RELAY_URL, "--no-browser", "--timeout-ms", "1000"], {
					home,
					pollIntervalMs: 10,
					log: () => {},
					fetch: async (_url, init) =>
						await new Promise<Response>((_resolve, reject) => {
							init?.signal?.addEventListener("abort", () => {
								createAborted = true;
								reject(new DOMException("Aborted", "AbortError"));
							});
						}),
				}),
			).rejects.toThrow("timed out");
			expect(createAborted).toBe(true);
			expect(Date.now() - startedAt).toBeLessThan(2_500);
		});
	}, 10_000);
});
