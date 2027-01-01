import { createHmac, timingSafeEqual } from "node:crypto";
import { type WebhookAdmissionReceipt, WebhookIdempotencyConflict } from "../../store/groups/monitors";
import { InvalidCoverageBoundsError } from "../../store/monitor-coverage";

export interface WebhookMonitor {
	readonly monitorId: string;
	readonly route: string;
	readonly eventType: string;
	readonly auth?: { kind: "hmac" | "bearer"; secret: string };
}
export function startWebhook(options: {
	bind?: string;
	port: number;
	exposeNonLoopback?: boolean;
	monitors: () => readonly WebhookMonitor[];
	submit: (monitorId: string, eventType: string, payload: unknown, idempotencyKey?: string) => string;
	lookup?: (monitorId: string, idempotencyKey: string) => WebhookAdmissionReceipt | undefined;
}): ReturnType<typeof Bun.serve> {
	const bind = options.bind ?? "127.0.0.1";
	const nonLoopback = bind !== "127.0.0.1" && bind !== "::1";
	if (nonLoopback && !options.exposeNonLoopback)
		throw new Error("non-loopback webhook binding requires exposeNonLoopback");
	const nonces = new Map<string, number>();
	return Bun.serve({
		hostname: bind,
		port: options.port,
		fetch: async (request) => {
			const url = new URL(request.url);
			const key = request.headers.get("idempotency-key");
			const lookup = request.method === "GET" && key !== null;
			const headers = lookup ? { "Cache-Control": "no-store" } : undefined;
			const reject = (status: number, message: string) => new Response(message, { status, headers });
			if ((request.method !== "POST" && !lookup) || !url.pathname.startsWith("/hook/")) return reject(404, "not found");
			const monitor = options.monitors().find((item) => item.route === url.pathname.slice(6));
			if (!monitor) return reject(404, "not found");
			if (key !== null && !/^[\x21-\x7e]{1,256}$/.test(key))
				return reject(400, "idempotency-key must be 1–256 visible ASCII characters without spaces");
			if (key !== null && !monitor.auth)
				return reject(401, "keyed admission and receipt lookup require configured webhook authentication");
			const length = Number(request.headers.get("content-length"));
			if (Number.isFinite(length) && length > 256 * 1024) return reject(413, "too large");
			const body = new Uint8Array(await request.arrayBuffer());
			if (body.byteLength > 256 * 1024) return reject(413, "too large");
			if ((nonLoopback && !monitor.auth) || (monitor.auth && !authenticated(request, body, monitor.auth, nonces)))
				return reject(401, "unauthorized");
			if (lookup) {
				if (!options.lookup) return reject(503, "receipt lookup unavailable");
				try {
					const receipt = options.lookup(monitor.monitorId, key);
					return receipt ? Response.json(receipt, { headers }) : reject(404, "not admitted");
				} catch {
					return reject(503, "receipt lookup unavailable");
				}
			}
			let payload: unknown;
			const decodedBody = WEBHOOK_DECODER.decode(body);
			try {
				payload = JSON.parse(decodedBody);
			} catch {
				payload = decodedBody;
			}
			try {
				const eventId = options.submit(monitor.monitorId, monitor.eventType, payload, key ?? undefined);
				return key === null
					? new Response(null, { status: 202 })
					: Response.json({ eventId, state: "admitted" }, { status: 202 });
			} catch (error) {
				if (error instanceof InvalidCoverageBoundsError) return new Response(error.message, { status: 400 });
				if (key === null) throw error;
				if (error instanceof WebhookIdempotencyConflict) return new Response(error.message, { status: 409 });
				return new Response("admission unavailable; reconcile receipt before retrying", { status: 503 });
			}
		},
	});
}
const WEBHOOK_DECODER = new TextDecoder();
const MAX_NONCES = 100_000;

function authenticated(
	request: Request,
	body: Uint8Array,
	auth: { kind: "hmac" | "bearer"; secret: string },
	nonces: Map<string, number>,
): boolean {
	if (auth.kind === "bearer")
		return equal(request.headers.get("authorization")?.replace(/^Bearer /, "") ?? "", auth.secret);
	const timestamp = Number(request.headers.get("x-gajaeway-timestamp"));
	const nonce = request.headers.get("x-gajaeway-nonce") ?? "";
	const now = Date.now();
	if (!Number.isFinite(timestamp) || !nonce || Math.abs(now / 1000 - timestamp) > 300 || nonces.has(nonce))
		return false;
	const signature = request.headers.get("x-gajaeway-signature") ?? "";
	const key = request.headers.get("idempotency-key");
	const scope = key === null ? "" : `${JSON.stringify([request.method, new URL(request.url).pathname, key])}.`;
	const expected = createHmac("sha256", auth.secret)
		.update(`${timestamp}.${nonce}.${scope}`)
		.update(body)
		.digest("hex");
	if (!equal(signature, expected)) return false;
	// Map preserves insertion order, so expired nonces sit strictly at the head: O(1) amortized eviction.
	const cutoff = now - 300_000;
	for (const [oldKey, at] of nonces) {
		if (at >= cutoff && nonces.size < MAX_NONCES) break;
		nonces.delete(oldKey);
	}
	nonces.set(nonce, now);
	return true;
}
function equal(a: string, b: string): boolean {
	const aa = Buffer.from(a);
	const bb = Buffer.from(b);
	return aa.length === bb.length && timingSafeEqual(aa, bb);
}
