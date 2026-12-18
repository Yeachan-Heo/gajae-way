import { expect, test } from "bun:test";
import {
	deliveryFailureIsAmbiguous,
	OutboundLimiter,
	RATE_LIMIT_MAX_RETRIES,
	SlackApiError,
	SlackRateLimitedError,
	SlackUnreadableResponseError,
	SlackWebApi,
} from "../src/api";

/** Decodes whichever encoding the client chose, so assertions read the parameters, not the wire format. */
function decodeBody(headers: Headers, raw: string): Record<string, unknown> {
	if (headers.get("content-type") === "application/x-www-form-urlencoded") {
		const decoded: Record<string, unknown> = {};
		for (const [key, value] of new URLSearchParams(raw)) decoded[key] = value;
		return decoded;
	}
	return JSON.parse(raw);
}

function fixture() {
	const requests: { url: string; headers: Headers; body: Record<string, unknown>; method?: string }[] = [];
	let response = () => Response.json({ ok: true });
	const api = new SlackWebApi("xoxb-secret", async (input, init) => {
		const headers = new Headers(init?.headers);
		requests.push({
			url: String(input),
			headers,
			body: decodeBody(headers, String(init?.body)),
			method: init?.method,
		});
		return response();
	});
	return {
		api,
		requests,
		respond: (next: () => Response) => {
			response = next;
		},
	};
}

test("Slack calls use JSON POST and the appropriate bearer token", async () => {
	const f = fixture();
	f.respond(() => Response.json({ ok: true, value: 42 }));
	expect(await f.api.call<{ ok: boolean; value: number }>("test.method", { key: "value" })).toEqual({
		ok: true,
		value: 42,
	});
	expect(f.requests[0]?.url).toBe("https://slack.com/api/test.method");
	expect(f.requests[0]?.method).toBe("POST");
	expect(f.requests[0]?.headers.get("authorization")).toBe("Bearer xoxb-secret");
	expect(f.requests[0]?.headers.get("content-type")).toBe("application/json");
	expect(f.requests[0]?.body).toEqual({ key: "value" });
	await f.api.connectionsOpen("xapp-secret");
	expect(f.requests[1]?.url).toBe("https://slack.com/api/apps.connections.open");
	expect(f.requests[1]?.headers.get("authorization")).toBe("Bearer xapp-secret");
});

test("Slack errors preserve HTTP status and platform code", async () => {
	const f = fixture();
	for (const [status, body, code] of [
		[200, { ok: false, error: "invalid_auth" }, "invalid_auth"],
		[503, { ok: false, error: "unavailable" }, "unavailable"],
	] as const) {
		f.respond(() => Response.json(body, { status }));
		const error = await f.api.call("test").catch((error: unknown) => error);
		expect(error).toBeInstanceOf(SlackApiError);
		expect((error as SlackApiError).status).toBe(status);
		expect((error as SlackApiError).code).toBe(code);
	}
	// A body Slack sent but we cannot read is NOT a definitive refusal: the write
	// may well have happened, so it stays ambiguous (not a SlackApiError).
	for (const text of ["not JSON", "null", "[]", "{}", '{"value":1}']) {
		f.respond(() => new Response(text));
		const error = await f.api.call("test").catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(SlackUnreadableResponseError);
		expect(error).not.toBeInstanceOf(SlackApiError);
		expect(deliveryFailureIsAmbiguous(error)).toBe(true);
	}
});

test("Slack reactions are idempotent only for already_reacted", async () => {
	const f = fixture();
	f.respond(() => Response.json({ ok: false, error: "already_reacted" }));
	await f.api.addReaction("C1", "1.2", "eyes");
	expect(f.requests[0]?.body).toEqual({ channel: "C1", timestamp: "1.2", name: "eyes" });
	f.respond(() => Response.json({ ok: false, error: "invalid_name" }));
	await expect(f.api.addReaction("C1", "1.2", "bad")).rejects.toMatchObject({ code: "invalid_name" });
});

test("Slack message wrappers send optional threads and disable unfurls", async () => {
	const f = fixture();
	await f.api.postMessage("C1", "hello");
	await f.api.postMessage("C1", "reply", "1.2");
	expect(f.requests[0]?.body).toEqual({ channel: "C1", text: "hello", mrkdwn: true, unfurl_links: false });
	expect(f.requests[1]?.body.thread_ts).toBe("1.2");
	await f.api.removeReaction("C1", "1.2", "wrench");
	expect(f.requests[2]?.body).toEqual({ channel: "C1", timestamp: "1.2", name: "wrench" });
	// Removing a reaction that is not there is idempotent; other refusals surface.
	f.respond(() => Response.json({ ok: false, error: "no_reaction" }));
	await f.api.removeReaction("C1", "1.2", "wrench");
	f.respond(() => Response.json({ ok: false, error: "not_allowed" }));
	await expect(f.api.removeReaction("C1", "1.2", "wrench")).rejects.toMatchObject({ code: "not_allowed" });
});

test("Slack identity and directory wrappers unwrap fields and history exposes cursors", async () => {
	const f = fixture();
	f.respond(() => Response.json({ ok: true, user: { id: "U1" }, channel: { id: "C1" } }));
	expect(await f.api.usersInfo("U1")).toEqual({ id: "U1" });
	expect(await f.api.conversationsInfo("C1")).toEqual({ id: "C1" });
	await f.api.authTest();
	expect(f.requests[2]?.url).toEndWith("auth.test");
	f.respond(() =>
		Response.json({ ok: true, messages: [{ ts: "1.2" }], has_more: true, response_metadata: { next_cursor: "next" } }),
	);
	expect(await f.api.conversationsHistory("C1", { limit: 3, inclusive: true })).toEqual({
		messages: [{ ts: "1.2" }],
		has_more: true,
		next_cursor: "next",
	});
	await f.api.conversationsReplies("C1", "1.2", { cursor: "next" });
	// Read methods go form-encoded: Slack ignores a JSON body on them and answers
	// invalid_arguments, which is how every recovery backfill was failing.
	for (const index of [0, 1, 3, 4]) {
		expect(f.requests[index]?.headers.get("content-type")).toBe("application/x-www-form-urlencoded");
	}
	expect(f.requests[2]?.headers.get("content-type")).toBe("application/json");
	expect(f.requests[3]?.body).toEqual({ channel: "C1", limit: "3", inclusive: "true" });
	expect(f.requests[4]?.body).toEqual({ channel: "C1", ts: "1.2", cursor: "next" });
});

test("form encoding omits undefined instead of sending the string undefined", async () => {
	const f = fixture();
	f.respond(() => Response.json({ ok: true, messages: [] }));
	await f.api.conversationsHistory("C1", { oldest: "1.0", cursor: undefined, limit: 200 });
	expect(f.requests[0]?.body).toEqual({ channel: "C1", oldest: "1.0", limit: "200" });
	expect("cursor" in (f.requests[0]?.body ?? {})).toBe(false);
});

test("Slack response URLs receive JSON without leaking the bot credential", async () => {
	const f = fixture();
	f.respond(() => new Response("ok"));
	await f.api.respond("https://hooks.slack.com/commands/secret", { text: "reply" });
	expect(f.requests[0]?.url).toBe("https://hooks.slack.com/commands/secret");
	expect(f.requests[0]?.body).toEqual({ text: "reply" });
	expect(f.requests[0]?.headers.has("authorization")).toBe(false);
	f.respond(() => new Response("unavailable", { status: 503 }));
	await expect(f.api.respond("https://hooks.slack.com/commands/secret", {})).rejects.toMatchObject({
		status: 503,
		code: "http_503",
	});
});

test("Slack server and transport errors are ambiguous while auth and payload rejections are definitive", () => {
	for (const code of ["invalid_auth", "not_authed", "invalid_arguments", "invalid_blocks"]) {
		expect(deliveryFailureIsAmbiguous(new SlackApiError(200, code))).toBe(false);
	}
	for (const code of ["internal_error", "fatal_error"]) {
		expect(deliveryFailureIsAmbiguous(new SlackApiError(200, code))).toBe(true);
	}
	expect(deliveryFailureIsAmbiguous(new SlackApiError(503, "unavailable"))).toBe(true);
	expect(deliveryFailureIsAmbiguous(new SlackApiError(400, "invalid_arguments"))).toBe(false);
	expect(deliveryFailureIsAmbiguous(new TypeError("network"))).toBe(true);
});

test("Slack structured server errors retain details and are not retried", async () => {
	for (const [status, code] of [
		[200, "internal_error"],
		[200, "fatal_error"],
		[503, "unavailable"],
		[503, "ratelimited"],
	] as const) {
		let calls = 0;
		const api = new SlackWebApi("token", {
			fetcher: async () => {
				calls++;
				return Response.json({ ok: false, error: code }, { status });
			},
			sleep: async () => {
				throw new Error("unexpected retry");
			},
		});
		const error = await api.call("chat.postMessage").catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(SlackApiError);
		expect(error).toMatchObject({ status, code });
		expect(deliveryFailureIsAmbiguous(error)).toBe(true);
		expect(calls).toBe(1);
	}
});

test("Slack 429 honours Retry-After with a bounded retry and then stays ambiguous", async () => {
	const requests: string[] = [];
	const sleeps: number[] = [];
	let remaining = 2;
	const api = new SlackWebApi("xoxb-secret", {
		fetcher: async (input) => {
			requests.push(String(input));
			if (remaining-- > 0) return new Response("{}", { status: 429, headers: { "retry-after": "2" } });
			return Response.json({ ok: true, done: true });
		},
		sleep: async (ms) => {
			sleeps.push(ms);
		},
	});
	expect(await api.call<{ done: boolean }>("chat.postMessage")).toMatchObject({ done: true });
	expect(requests).toHaveLength(3);
	expect(sleeps).toEqual([2000, 2000]);
	// Still limited after the budget: not a SlackApiError, so the delivery stays ambiguous.
	const limitedSleeps: number[] = [];
	let limitedCalls = 0;
	const always = new SlackWebApi("xoxb-secret", {
		fetcher: async () => {
			limitedCalls++;
			return new Response("{}", { status: 429, headers: { "retry-after": "1000" } });
		},
		sleep: async (ms) => {
			limitedSleeps.push(ms);
		},
	});
	const error = await always.call("chat.postMessage").catch((caught: unknown) => caught);
	expect(error).toBeInstanceOf(SlackRateLimitedError);
	expect(error).not.toBeInstanceOf(SlackApiError);
	expect(deliveryFailureIsAmbiguous(error)).toBe(true);
	expect((error as SlackRateLimitedError).attempts).toBe(RATE_LIMIT_MAX_RETRIES + 1);
	expect(limitedCalls).toBe(RATE_LIMIT_MAX_RETRIES + 1);
	expect(limitedSleeps).toEqual(Array(RATE_LIMIT_MAX_RETRIES).fill(30_000));
	// A body-level `ratelimited` with HTTP 200 is the same signal.
	const bodyLimited = new SlackWebApi("xoxb-secret", {
		fetcher: async () => Response.json({ ok: false, error: "ratelimited" }),
	});
	await expect(bodyLimited.call("chat.postMessage")).rejects.toBeInstanceOf(SlackRateLimitedError);
});

test("Slack outbound limiter paces one channel and routes api writes with the right priority", async () => {
	let clock = 0;
	const sleeps: number[] = [];
	const limiter = new OutboundLimiter(
		1000,
		() => clock,
		async (ms) => {
			sleeps.push(ms);
			clock += ms;
		},
	);
	await limiter.acquire("C1", "delivery"); // t=0, next slot 1000
	const cosmetic = limiter.acquire("C1", "cosmetic"); // wants 1000
	await limiter.acquire("C2", "delivery"); // other channel: no wait
	await cosmetic;
	// The cosmetic waited exactly one interval on C1; C2 never waited.
	expect(sleeps[0]).toBe(1000);
	// Writes through the api go through the limiter; every write took a slot.
	const calls: string[] = [];
	const api = new SlackWebApi("xoxb-secret", {
		fetcher: async (input) => {
			calls.push(String(input).split("/api/")[1] ?? "");
			return Response.json({ ok: true, ts: "1.0", channel: "C1" });
		},
		limiter,
	});
	const before = sleeps.length;
	await api.removeReaction("C1", "1.0", "wrench");
	await api.postMessage("C1", "reply");
	expect(calls).toEqual(["reactions.remove", "chat.postMessage"]);
	expect(sleeps.length).toBeGreaterThan(before);
});

test("Slack body-level ratelimited goes through the same bounded retry as a 429", async () => {
	let remaining = 2;
	const sleeps: number[] = [];
	const api = new SlackWebApi("xoxb-secret", {
		fetcher: async () =>
			remaining-- > 0
				? Response.json({ ok: false, error: "ratelimited" }, { headers: { "retry-after": "3" } })
				: Response.json({ ok: true }),
		sleep: async (ms) => {
			sleeps.push(ms);
		},
	});
	await api.call("chat.postMessage");
	expect(sleeps).toEqual([3000, 3000]);
	const always = new SlackWebApi("xoxb-secret", {
		fetcher: async () => Response.json({ ok: false, error: "ratelimited" }),
		sleep: async () => {},
	});
	const error = await always.call("chat.postMessage").catch((caught: unknown) => caught);
	expect(error).toBeInstanceOf(SlackRateLimitedError);
	expect((error as SlackRateLimitedError).attempts).toBe(RATE_LIMIT_MAX_RETRIES + 1);
	// Retry-After above the cap is clamped; a missing header uses the default.
	const capped = new SlackWebApi("xoxb-secret", {
		fetcher: async () => new Response("{}", { status: 429, headers: { "retry-after": "999" } }),
		sleep: async () => {},
	});
	expect(((await capped.call("x").catch((c: unknown) => c)) as SlackRateLimitedError).retryAfterMs).toBe(30_000);
});

test("Slack outbound limiter cancellation removes a queued waiter without consuming a slot", async () => {
	let clock = 0;
	const sleepers: Array<{ ms: number; resolve: () => void }> = [];
	const limiter = new OutboundLimiter(
		100,
		() => clock,
		(ms) =>
			new Promise<void>((resolve) => {
				sleepers.push({
					ms,
					resolve: () => {
						clock += ms;
						resolve();
					},
				});
			}),
	);
	const flush = async () => {
		for (let i = 0; i < 5; i++) await Promise.resolve();
	};
	await limiter.acquire("C1", "delivery"); // t=0, reserves t=100
	const controller = new AbortController();
	const queued = limiter.acquire("C1", "delivery", controller.signal);
	expect(sleepers[1]?.ms).toBe(100);
	expect(limiter.pendingMs("C1")).toBe(200); // reserved slot + queued waiter
	controller.abort(new Error("upload deadline"));
	await expect(queued).rejects.toThrow("upload deadline");
	expect(limiter.pendingMs("C1")).toBe(100);
	// Waking the drain with the waiter gone must not hand it a slot.
	sleepers[1]?.resolve();
	await flush();
	expect(limiter.pendingMs("C1")).toBe(0);
	// The next delivery therefore waits only for its own interval, not an orphan's.
	let acquired = false;
	const next = limiter.acquire("C1", "delivery").then(() => {
		acquired = true;
	});
	for (let i = 0; i < 20 && !acquired; i++) await Bun.sleep(0);
	expect(acquired).toBe(true);
	await next;
	expect(limiter.pendingMs("C1")).toBe(100);
});

test("a timed-out upload queued on the channel limiter leaves later delivery timing untouched", async () => {
	let clock = 0;
	const sleepers: Array<{ ms: number; resolve: () => void }> = [];
	const limiter = new OutboundLimiter(
		1000,
		() => clock,
		(ms) =>
			new Promise<void>((resolve) => {
				sleepers.push({ ms, resolve });
			}),
	);
	await limiter.acquire("C1", "delivery"); // t=0, reserves t=1000
	const calls: string[] = [];
	const api = new SlackWebApi("token", {
		limiter,
		uploadTimeoutMs: 20,
		fetcher: async (input) => {
			calls.push(String(input));
			return Response.json({ ok: true, ts: "1.0", channel: "C1" });
		},
	});
	const error = await api
		.uploadFile("C1", { name: "a.wav", bytes: new Uint8Array([1]) })
		.catch((caught: unknown) => caught);
	expect(error).toBeInstanceOf(SlackApiError);
	expect(calls).toEqual([]);
	expect(limiter.pendingMs("C1")).toBe(1000); // the queued upload waiter is gone
	clock = 1000;
	sleepers[1]?.resolve();
	for (let i = 0; i < 5; i++) await Promise.resolve();
	expect(limiter.pendingMs("C1")).toBe(0); // the abandoned waiter never advanced nextAt
	let sent = false;
	const delivery = api.postMessage("C1", "reply").then(() => {
		sent = true;
	});
	for (let i = 0; i < 20 && !sent; i++) await Bun.sleep(0);
	expect(sent).toBe(true);
	await delivery;
	expect(calls).toEqual(["https://slack.com/api/chat.postMessage"]);
});

test("Slack outbound limiter dispatches waiting deliveries before cosmetics and drains to idle", async () => {
	let clock = 0;
	const sleeping: Array<() => void> = [];
	const limiter = new OutboundLimiter(
		100,
		() => clock,
		(ms) =>
			new Promise<void>((resolve) => {
				sleeping.push(() => {
					clock += ms;
					resolve();
				});
			}),
	);
	const order: string[] = [];
	// First slot is taken immediately; the rest queue behind it.
	await limiter.acquire("C1", "delivery");
	const cosmetic = limiter.acquire("C1", "cosmetic").then(() => order.push("cosmetic"));
	const deliveries = Array.from({ length: 5 }, (_, i) =>
		limiter.acquire("C1", "delivery").then(() => order.push(`delivery-${i}`)),
	);
	// Another channel is independent: no wait at all.
	await limiter.acquire("C2", "delivery");
	expect(limiter.pendingMs("C1")).toBe(100 + 6 * 100);
	while (sleeping.length > 0) {
		sleeping.shift()?.();
		await Promise.resolve();
		await Promise.resolve();
	}
	await Promise.all([cosmetic, ...deliveries]);
	// Every delivery went first, regardless of the cosmetic arriving before them.
	expect(order).toEqual(["delivery-0", "delivery-1", "delivery-2", "delivery-3", "delivery-4", "cosmetic"]);
	// Once the last slot has elapsed the lane is idle and forgotten.
	clock += 1000;
	expect(limiter.pendingMs("C1")).toBe(0);
	expect(limiter.pendingMs("C2")).toBe(0);
});

for (const phase of ["reservation", "transfer", "completion"] as const) {
	for (const stall of ["fetch", "body", "retry"] as const) {
		if (phase === "transfer" && stall !== "fetch") continue;
		test(`upload deadline aborts stalled ${phase} ${stall} and releases settlement`, async () => {
			const signals: AbortSignal[] = [];
			const calls: string[] = [];
			let release: (() => void) | undefined;
			const pending = new Promise<void>((resolve) => {
				release = resolve;
			});
			const api = new SlackWebApi("token", {
				uploadTimeoutMs: 20,
				sleep: () => pending,
				fetcher: async (url, init) => {
					const stage = String(url).includes("getUploadURLExternal")
						? "reservation"
						: String(url).includes("completeUploadExternal")
							? "completion"
							: "transfer";
					calls.push(stage);
					expect(init?.signal).toBeInstanceOf(AbortSignal);
					signals.push(init?.signal as AbortSignal);
					if (stage === phase) {
						if (stall === "fetch") await pending; // Deliberately ignores AbortSignal.
						if (stall === "retry") return new Response(null, { status: 429, headers: { "retry-after": "30" } });
						if (stall === "body") return new Response(new ReadableStream({ start() {} }));
					}
					return Response.json({ ok: true, upload_url: "https://upload.slack.test/file", file_id: "F1" });
				},
			});
			const settled: string[] = [];
			const error = await api
				.uploadFile("C1", { name: "a.wav", bytes: new Uint8Array([1]) })
				.catch((caught: unknown) => {
					settled.push("upload");
					return caught;
				});
			settled.push("next delivery");
			expect(settled).toEqual(["upload", "next delivery"]);
			expect(error).toBeInstanceOf(Error);
			expect(deliveryFailureIsAmbiguous(error)).toBe(phase === "completion");
			expect(signals.every((signal) => signal.aborted && signal === signals[0])).toBe(true);
			const expectedCalls = ["reservation", "transfer", "completion"].slice(
				0,
				["reservation", "transfer", "completion"].indexOf(phase) + 1,
			);
			expect(calls).toEqual(expectedCalls);
			release?.();
			await new Promise((resolve) => setTimeout(resolve, 5));
			expect(calls).toEqual(expectedCalls); // No late completion or retry after cancellation.
		}, 1000);
	}
}

test("upload shares one deadline signal and preserves the external upload contract", async () => {
	const signals: AbortSignal[] = [];
	const reservations: string[] = [];
	const api = new SlackWebApi("secret", {
		uploadTimeoutMs: 20,
		fetcher: async (url, init) => {
			signals.push(init?.signal as AbortSignal);
			if (String(url).includes("getUploadURLExternal"))
				return Response.json({ ok: true, upload_url: "https://upload.slack.test/file", file_id: "F1" });
			if (String(url).includes("completeUploadExternal")) {
				expect(Object.fromEntries(new URLSearchParams(String(init?.body)))).toEqual({
					files: JSON.stringify([{ id: "F1", title: "a.wav" }]),
					channel_id: "C1",
					thread_ts: "1.2",
					initial_comment: "audio",
				});
			} else {
				expect(new Headers(init?.headers).has("authorization")).toBe(false);
				expect(init?.body).toEqual(new Uint8Array([1]));
			}
			return Response.json({ ok: true });
		},
	});
	await api.uploadFile("C1", { name: "a.wav", bytes: new Uint8Array([1]) }, "1.2", "audio", (id) =>
		reservations.push(id),
	);
	expect(reservations).toEqual(["F1"]);
	expect(signals).toHaveLength(3);
	await new Promise((resolve) => setTimeout(resolve, 30));
	expect(signals.every((signal) => signal === signals[0] && !signal.aborted)).toBe(true);
});
