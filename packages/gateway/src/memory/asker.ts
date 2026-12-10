import { randomBytes, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import { type Audience, assertOutsideAgentRoots, PRINCIPAL_RE } from "./records";

/**
 * Who a memory query is answered for is decided by the runtime, never by the
 * agent. The gateway mints an opaque turn token bound to the audience derived
 * from the turn's verified trigger; the query surface accepts only that token
 * (or the owner's local credential) and ignores any asker/audience the caller
 * claims.
 */

const DEFAULT_TURN_TOKEN_TTL_MS = 15 * 60_000;

export function principal(platform: string, id: string): string | undefined {
	const value = `${platform}:${id}`;
	return PRINCIPAL_RE.test(value) ? value : undefined;
}

/**
 * Audience of an answer in the turn's conversation.
 *
 * No verified human trigger (bot author, lane report, monitor/cron, work lane,
 * loopback REPL) resolves to `none`: such turns see public records only. This
 * is fail-closed, deliberately NOT "owner": an unattended turn has no human to
 * answer to, so nobody's private memory is opened on its behalf.
 *
 * A DM's readers are its human participant. A group conversation is `members`
 * only when the adapter supplied the membership at answer time; otherwise it is
 * treated as the whole organisation (`org`).
 */
export function audienceForTurn(input: {
	readonly origin: OriginRef;
	readonly authorId?: string;
	readonly authorIsBot?: boolean;
	readonly laneReport?: boolean;
	readonly members?: readonly string[];
}): Audience {
	const { origin } = input;
	if (!input.authorId || input.authorIsBot || input.laneReport) return { kind: "none" };
	if (origin.platform !== "slack" && origin.platform !== "discord" && origin.platform !== "telegram")
		return { kind: "none" };
	const requester = principal(origin.platform, input.authorId);
	if (!requester) return { kind: "none" };
	if (origin.kind === "dm") return { kind: "members", members: [requester], requester };
	if (input.members) {
		const members = input.members.map((id) => principal(origin.platform, id));
		if (members.every((member): member is string => member !== undefined) && members.includes(requester))
			return { kind: "members", members: [...new Set(members)].sort(), requester };
	}
	return { kind: "org", requester };
}

export class TurnAudienceRegistry {
	readonly #bindings = new Map<string, { readonly audience: Audience; readonly expiresAt: number }>();

	mint(audience: Audience, ttlMs = DEFAULT_TURN_TOKEN_TTL_MS, now = Date.now()): string {
		this.#sweep(now);
		const token = `mt_${randomBytes(24).toString("base64url")}`;
		this.#bindings.set(token, { audience, expiresAt: now + ttlMs });
		return token;
	}

	revoke(token: string): void {
		this.#bindings.delete(token);
	}

	resolve(token: string, now = Date.now()): Audience | undefined {
		const binding = this.#bindings.get(token);
		if (!binding) return undefined;
		if (now >= binding.expiresAt) {
			this.#bindings.delete(token);
			return undefined;
		}
		return binding.audience;
	}

	#sweep(now: number): void {
		for (const [token, binding] of this.#bindings) if (now >= binding.expiresAt) this.#bindings.delete(token);
	}
}

/** The owner's local credential: a secret file outside the agent roots plus the owner's principal. */
export interface OwnerAuth {
	readonly token: string;
	readonly principal: string;
}

export async function loadOwnerAuth(home: string): Promise<OwnerAuth | undefined> {
	const file = process.env.GAJAEWAY_MEMORY_OWNER_TOKEN_FILE;
	const owner = process.env.GAJAEWAY_MEMORY_OWNER;
	if (!file || !owner || !PRINCIPAL_RE.test(owner)) return undefined;
	const real = await assertOutsideAgentRoots("owner token", file, [join(home, "workspace"), join(home, "memory")]);
	const token = (await readFile(real, "utf8")).trim();
	return token.length >= 16 ? { token, principal: owner } : undefined;
}

function sameSecret(left: string, right: string): boolean {
	const a = Buffer.from(left);
	const b = Buffer.from(right);
	return a.length === b.length && timingSafeEqual(a, b);
}

/** The verified owner principal for owner-only operations, from the owner credential only. */
export function resolveOwner(params: Readonly<Record<string, unknown>>, ownerAuth?: OwnerAuth): string | undefined {
	return ownerAuth && typeof params.ownerToken === "string" && sameSecret(params.ownerToken, ownerAuth.token)
		? ownerAuth.principal
		: undefined;
}

/**
 * Audience for a query request. Only a live turn token or the owner credential
 * counts; any `asker`, `audience` or similar field in the request is ignored.
 * Nothing verified resolves to `none`.
 */
export function resolveAudience(
	params: Readonly<Record<string, unknown>>,
	registry: TurnAudienceRegistry,
	ownerAuth?: OwnerAuth,
	now = Date.now(),
): Audience {
	if (typeof params.turnToken === "string") {
		const audience = registry.resolve(params.turnToken, now);
		if (audience) return audience;
	}
	const owner = resolveOwner(params, ownerAuth);
	if (owner) return { kind: "members", members: [owner], requester: owner, ownerLocal: true };
	return { kind: "none" };
}
