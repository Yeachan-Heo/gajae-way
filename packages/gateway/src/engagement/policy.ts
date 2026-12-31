import {
	channelPolicyAdmitsBotChatter,
	type EngagementContext,
	evaluateChannelEngagement,
	type OriginRef,
	originKey,
} from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../config";

/** Rolling window the runaway rate limiter measures bot admissions over. */
export const BOT_AUDIENCE_RATE_WINDOW_MS = 60_000;
/**
 * Bot admissions allowed per origin inside one window when nothing is
 * configured. Collaboration between agents runs far below it; a bot-to-bot
 * reply loop crosses it within seconds, which is exactly what it exists to stop.
 */
export const DEFAULT_BOT_AUDIENCE_TURNS_PER_WINDOW = 30;
/** Bound on the retained admission ids so a long bot conversation cannot grow the meta row without limit. */
const MAX_TRACKED_ADMISSIONS = 64;

/** An admission kept refund-eligible after it rolled out of the bounded id window. */
interface RetainedBotAdmission {
	readonly id: string;
	readonly at: number;
}

/** Durable per-origin state for the bot-audience admission guard. */
export interface BotAudienceTurnState {
	/** Ids of admitted bot turns still eligible for a refund. */
	readonly admissions: readonly string[];
	/**
	 * Unanswered admissions outside the bounded rolling id window. Retained until
	 * answered, refunded, or cleared by a human message so a delayed late-watch
	 * refund can still decrement its own count and rate-window timestamp.
	 */
	readonly retainedAdmissions: readonly RetainedBotAdmission[];
	/** Consecutive bot turns since the last human message. */
	readonly count: number;
	/** Admission timestamps inside the rate window; a human message does NOT clear these. */
	readonly recent: readonly number[];
}

/** Resolved per-origin bot-audience budget. */
export interface BotAudienceLimits {
	/** Consecutive bot turns allowed before a human message is required. Undefined is unlimited. */
	readonly maxConsecutiveTurns?: number;
	/** Bot admissions allowed per origin inside {@link BOT_AUDIENCE_RATE_WINDOW_MS}. Always finite. */
	readonly maxTurnsPerWindow: number;
}

export type BotAudienceDeclineReason = "budget_spent" | "rate_limited";

export type BotAudienceAdmission =
	| { readonly admit: true }
	| { readonly admit: false; readonly reason: BotAudienceDeclineReason };

/** Minimal durable metadata surface used by the engagement guard. */
export interface BotAudienceTurnStore {
	metaGet(key: string): string | undefined;
	metaSet(key: string, value: string): void;
	metaDelete?(key: string): void;
}

const BOT_AUDIENCE_STATE_PREFIX = "bot-audience-state:";
const BOT_AUDIENCE_DECLINES_KEY = "bot-audience-declines";
const BOT_AUDIENCE_RATE_LIMITED_KEY = "bot-audience-rate-limited";

function botAudienceStateKey(originKey: string): string {
	return `${BOT_AUDIENCE_STATE_PREFIX}${originKey}`;
}

const EMPTY_STATE: BotAudienceTurnState = { admissions: [], retainedAdmissions: [], count: 0, recent: [] };

/**
 * Unreadable state fails closed on the consecutive budget: a corrupt row must
 * not hand out an unbounded run of bot turns. `count` is deliberately large
 * rather than 1 so every configured cap treats it as spent; the next human
 * message clears it.
 */
const UNREADABLE_STATE: BotAudienceTurnState = {
	admissions: [],
	retainedAdmissions: [],
	count: Number.MAX_SAFE_INTEGER,
	recent: [],
};

function parseState(raw: string | undefined): BotAudienceTurnState {
	if (raw === undefined) return EMPTY_STATE;
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!parsed || typeof parsed !== "object") return UNREADABLE_STATE;
		const value = parsed as {
			admissions?: unknown;
			retainedAdmissions?: unknown;
			count?: unknown;
			recent?: unknown;
		};
		const admissions = Array.isArray(value.admissions)
			? value.admissions.filter((entry): entry is string => typeof entry === "string")
			: [];
		const retainedAdmissions = Array.isArray(value.retainedAdmissions)
			? value.retainedAdmissions.flatMap((entry): RetainedBotAdmission[] => {
					if (!entry || typeof entry !== "object") return [];
					const item = entry as { id?: unknown; at?: unknown };
					return typeof item.id === "string" && typeof item.at === "number" && Number.isFinite(item.at)
						? [{ id: item.id, at: item.at }]
						: [];
				})
			: [];
		const recent = Array.isArray(value.recent)
			? value.recent.filter((entry): entry is number => typeof entry === "number" && Number.isFinite(entry))
			: [];
		if (typeof value.count !== "number" || !Number.isSafeInteger(value.count) || value.count < 0)
			return UNREADABLE_STATE;
		return {
			admissions: admissions.slice(-MAX_TRACKED_ADMISSIONS),
			retainedAdmissions,
			count: value.count,
			recent,
		};
	} catch {
		return UNREADABLE_STATE;
	}
}

function withinWindow(recent: readonly number[], now: number): readonly number[] {
	return recent.filter((at) => at > now - BOT_AUDIENCE_RATE_WINDOW_MS && at <= now);
}

/**
 * Bounds opt-in bot collaboration per conversation on two independent axes.
 *
 * - A configurable consecutive-turn budget, unlimited unless a channel or the
 *   global default sets one. Multi-agent threads are a normal usage pattern, so
 *   `audience: "all"` means "bot messages are turns", not "one bot turn".
 * - An always-on rolling-window rate limit, which is what actually stops two
 *   bots answering each other forever. It is not reset by a human message.
 *
 * Declined messages still enter the context ledger.
 */
export class BotAudienceTurnGuard {
	readonly #store: BotAudienceTurnStore | undefined;
	readonly #memory = new Map<string, BotAudienceTurnState>();
	#declines: number | undefined;
	#rateLimited: number | undefined;

	constructor(store?: BotAudienceTurnStore) {
		this.#store = store;
	}

	canAdmit(originKey: string, limits: BotAudienceLimits, now = Date.now()): BotAudienceAdmission {
		const state = this.#state(originKey);
		if (limits.maxConsecutiveTurns !== undefined && state.count >= limits.maxConsecutiveTurns)
			return { admit: false, reason: "budget_spent" };
		if (withinWindow(state.recent, now).length >= limits.maxTurnsPerWindow)
			return { admit: false, reason: "rate_limited" };
		return { admit: true };
	}

	/** Consecutive bot turns already admitted for this origin, for operator diagnosis. */
	consecutiveTurns(originKey: string): number {
		return this.#state(originKey).count;
	}

	/** Bot turns admitted for this origin inside the current rate window. */
	windowedTurns(originKey: string, now = Date.now()): number {
		return withinWindow(this.#state(originKey).recent, now).length;
	}

	recordBotAdmission(originKey: string, admissionId?: string, now = Date.now()): void {
		const state = this.#state(originKey);
		if (
			admissionId !== undefined &&
			(state.admissions.includes(admissionId) || state.retainedAdmissions.some((entry) => entry.id === admissionId))
		)
			return;
		const admissions = admissionId === undefined ? state.admissions : [...state.admissions, admissionId];
		const retainedAdmissions =
			admissionId === undefined
				? state.retainedAdmissions
				: [...state.retainedAdmissions, { id: admissionId, at: now }];
		this.#save(originKey, {
			admissions: admissions.slice(-MAX_TRACKED_ADMISSIONS),
			retainedAdmissions,
			count: state.count + 1,
			recent: [...withinWindow(state.recent, now), now],
		});
	}

	/** An answered admission is no longer refund-eligible after it leaves the rolling history. */
	acknowledgeBotAdmission(originKey: string, admissionId?: string): void {
		if (admissionId === undefined) return;
		const state = this.#state(originKey);
		if (!state.retainedAdmissions.some((entry) => entry.id === admissionId)) return;
		this.#save(originKey, {
			...state,
			retainedAdmissions: state.retainedAdmissions.filter((entry) => entry.id !== admissionId),
		});
	}

	/** Refund only the admission whose terminal reply slot remained unsatisfied. */
	releaseUnansweredAdmission(originKey: string, admissionId?: string): void {
		const state = this.#state(originKey);
		if (state.count === 0) return;
		const tracked = state.admissions.length > 0 || state.retainedAdmissions.length > 0;
		const inRolling = admissionId !== undefined && state.admissions.includes(admissionId);
		const retainedIndex =
			admissionId === undefined ? -1 : state.retainedAdmissions.findIndex((entry) => entry.id === admissionId);
		if (admissionId !== undefined && tracked && !inRolling && retainedIndex < 0) return;
		let admissions: readonly string[];
		let retainedAdmissions: readonly RetainedBotAdmission[];
		let recent: readonly number[];
		if (admissionId === undefined) {
			admissions = state.admissions.slice(1);
			retainedAdmissions = state.retainedAdmissions.slice(1);
			recent = state.recent.slice(0, -1);
		} else if (inRolling) {
			admissions = state.admissions.filter((id) => id !== admissionId);
			retainedAdmissions =
				retainedIndex >= 0
					? state.retainedAdmissions.filter((entry) => entry.id !== admissionId)
					: state.retainedAdmissions;
			// Late watches settle out of order. Both lists append in admission order
			// but age out from the front independently, so align from the newest end.
			const newer = state.admissions.length - 1 - state.admissions.indexOf(admissionId);
			recent = state.recent.filter((_, index) => index !== state.recent.length - 1 - newer);
		} else if (retainedIndex >= 0) {
			admissions = state.admissions;
			const removed = state.retainedAdmissions[retainedIndex];
			retainedAdmissions = state.retainedAdmissions.filter((entry) => entry.id !== admissionId);
			const atIndex = state.recent.lastIndexOf(removed.at);
			recent = atIndex >= 0 ? state.recent.filter((_, index) => index !== atIndex) : state.recent;
		} else {
			admissions = state.admissions;
			retainedAdmissions = state.retainedAdmissions;
			recent = state.recent.slice(0, -1);
		}
		const count = Math.max(0, state.count - 1);
		if (count === 0 && recent.length === 0 && admissions.length === 0 && retainedAdmissions.length === 0)
			this.#delete(originKey);
		else this.#save(originKey, { admissions, retainedAdmissions, count, recent });
	}

	/** A human message clears the consecutive budget. The runaway rate window survives it. */
	recordHumanMessage(originKey: string, now = Date.now()): void {
		const state = this.#state(originKey);
		const recent = withinWindow(state.recent, now);
		if (recent.length === 0) {
			this.#delete(originKey);
			return;
		}
		if (
			state.count === 0 &&
			state.admissions.length === 0 &&
			state.retainedAdmissions.length === 0 &&
			recent.length === state.recent.length
		)
			return;
		this.#save(originKey, { admissions: [], retainedAdmissions: [], count: 0, recent });
	}

	/**
	 * Count operator-visible declines; callers pass false for unaddressed bot
	 * chatter. A rate-limited decline is always counted on its own axis, because
	 * the runaway guard firing is an operational event regardless of addressing.
	 */
	recordBotAudienceDecline(addressed = true, reason: BotAudienceDeclineReason = "budget_spent"): void {
		if (reason === "rate_limited") {
			const limited = this.botAudienceRateLimited() + 1;
			this.#rateLimited = limited;
			this.#store?.metaSet(BOT_AUDIENCE_RATE_LIMITED_KEY, String(limited));
		}
		if (!addressed) return;
		const next = this.botAudienceDeclines() + 1;
		this.#declines = next;
		this.#store?.metaSet(BOT_AUDIENCE_DECLINES_KEY, String(next));
	}

	botAudienceRateLimited(): number {
		if (this.#rateLimited !== undefined) return this.#rateLimited;
		const parsed = Number.parseInt(this.#store?.metaGet(BOT_AUDIENCE_RATE_LIMITED_KEY) ?? "0", 10);
		this.#rateLimited = Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : 0;
		return this.#rateLimited;
	}

	botAudienceDeclines(): number {
		if (this.#declines !== undefined) return this.#declines;
		const parsed = Number.parseInt(this.#store?.metaGet(BOT_AUDIENCE_DECLINES_KEY) ?? "0", 10);
		this.#declines = Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : 0;
		return this.#declines;
	}

	#state(originKey: string): BotAudienceTurnState {
		if (this.#store) return parseState(this.#store.metaGet(botAudienceStateKey(originKey)));
		return this.#memory.get(originKey) ?? EMPTY_STATE;
	}

	#save(originKey: string, state: BotAudienceTurnState): void {
		const value = JSON.stringify(state);
		if (this.#store) this.#store.metaSet(botAudienceStateKey(originKey), value);
		else this.#memory.set(originKey, state);
	}

	#delete(originKey: string): void {
		if (this.#store?.metaDelete) this.#store.metaDelete(botAudienceStateKey(originKey));
		else if (this.#store) this.#store.metaSet(botAudienceStateKey(originKey), JSON.stringify(EMPTY_STATE));
		else this.#memory.delete(originKey);
	}
}

export interface EngagementDecision {
	readonly engaged: boolean;
	readonly botAudienceAdmission: boolean;
}

/** Decision result of Slack guest policy check: drop or allow. */
export type GuestPolicyDecision = "drop" | "allow";

/**
 * Slack guest policy. Only Slack origins carry a trust the adapter verified. A
 * guest, or an unverified author when `failClosed` is not false, is dropped in DMs
 * and handled per `channel` elsewhere; the owner and `allowUsers` are never
 * dropped, and `denyUsers` always are. Defaults: dm=drop, channel=allow.
 */
export function checkSlackGuestPolicy(
	engagement: EngagementContext | undefined,
	origin: Pick<OriginRef, "platform" | "kind">,
	config: GatewayConfig,
	connection?: { readonly platformOwnerIds?: readonly string[]; readonly platformOwnerPlatform?: string },
): GuestPolicyDecision {
	if (origin.platform !== "slack") return "allow";
	const authorId = engagement?.authorId;
	if (authorId === undefined || ownerIdMatches(authorId, config, connection, origin.platform)) return "allow";
	const policy = config.slack?.guestPolicy;
	if (policy?.denyUsers?.includes(authorId)) return "drop";
	if (policy?.allowUsers?.includes(authorId)) return "allow";
	const trust = engagement?.trust;
	const isTrustMissing = trust === undefined && policy?.failClosed !== false;
	const guest = trust === "guest" || (trust === "unverified" && policy?.failClosed !== false) || isTrustMissing;
	if (!guest) return "allow";
	return origin.kind === "dm" ? (policy?.dm ?? "drop") : (policy?.channel ?? "allow");
}

export function decideEngagement(
	origin: Pick<OriginRef, "platform" | "kind" | "conversationId" | "parentId">,
	engagement: EngagementContext | undefined,
	config: GatewayConfig,
	/**
	 * True when the persona is already talking in THIS thread (see
	 * `threadFollowUpEngaged`). A thread is its own origin, so the mention that
	 * opened it is the addressing act for the whole thread: re-mentioning on every
	 * line is noise nobody types, and without this a reply to the persona's own
	 * answer was dropped by the closed/mention-open gate (live, Slack,
	 * 2026-09-17). Authorisation is NOT relaxed: a closed channel still admits
	 * only owner/allowlist authors, and audience rules still decide bots.
	 */
	threadFollowUp = false,
	mutedThread = false,
	connection?: { readonly platformOwnerIds?: readonly string[]; readonly platformOwnerPlatform?: string },
): EngagementDecision {
	// An adapter that already knows the room moved past this message records it
	// and asks for nothing more. Checked before every other gate, loopback
	// included, because it is a statement about the message, not the author.
	if (engagement?.contextOnly === true) return { engaged: false, botAudienceAdmission: false };
	if (origin.platform === "loopback") return { engaged: true, botAudienceAdmission: false };
	// Check Slack guest policy: drops block the turn entirely
	const guestDecision = checkSlackGuestPolicy(engagement, origin, config, connection);
	if (guestDecision === "drop") {
		const authorId = engagement?.authorId ?? "unknown";
		const place = `slack ${origin.kind}${origin.kind === "channel" ? ` #${origin.conversationId}` : ""}`;
		console.info(`gateway guest-policy drop authorId=${authorId} origin=${place} reason=guest_${origin.kind}_policy`);
		return { engaged: false, botAudienceAdmission: false };
	}
	if (origin.kind === "dm")
		return { engaged: dmEngaged(engagement, config, connection, origin), botAudienceAdmission: false };
	if (mutedThread && !threadMuteAddressed(engagement, origin, config))
		return { engaged: false, botAudienceAdmission: false };
	if (!engagement?.group) return { engaged: false, botAudienceAdmission: false };
	const policy = resolveChannelPolicy(origin, config);
	return evaluateChannelEngagement({
		policy,
		authorIsBot: engagement.authorIsBot === true,
		addressed: engagement.mentioned || (origin.kind === "thread" && threadFollowUp),
		authorized: closedAuthorAuthorized(engagement.authorId, config, connection, origin),
	});
}

/**
 * The durable mute key of the visible thread a message belongs to, or undefined
 * when the message is not in a thread. Older Slack adapters kept a reply under the
 * persona's own message on the channel session, and rows recorded that way still
 * name their thread by `replyTo.messageId` (`channel:thread_ts`), which is exactly
 * the conversation id a thread origin for that root carries.
 */
export function threadMuteKey(
	origin: Pick<OriginRef, "platform" | "kind" | "conversationId">,
	key: string,
	engagement: EngagementContext | undefined,
): string | undefined {
	if (origin.kind === "thread") return key;
	const root = engagement?.replyTo?.messageId;
	if (origin.platform !== "slack" || origin.kind !== "channel" || !root) return undefined;
	return originKey({ platform: "slack", kind: "thread", conversationId: root, parentId: origin.conversationId });
}

/**
 * Whether a message in a muted thread addresses the persona and so unmutes it.
 * A channel's open policy is not an explicit mention. An adapter that predates
 * `explicitMention` reports a mention only as `mentioned`, which is honoured
 * except in an `open` channel, where such an adapter sets `mentioned` on every
 * message and it says nothing about addressing. Slack's `replyTo` always names
 * the thread root, so in a thread rooted at the persona's own message every reply
 * carries `replyTo.fromSelf`: that is thread membership, not a reply, and only a
 * mention unmutes it. The Slack adapter also sets `mentioned` on every such reply, so
 * there the legacy fallback says nothing either and only `explicitMention` counts.
 */
export function threadMuteAddressed(
	engagement: EngagementContext | undefined,
	origin: Pick<OriginRef, "platform" | "kind" | "conversationId" | "parentId">,
	config: GatewayConfig,
): boolean {
	if (engagement?.explicitMention === true) return true;
	if (
		engagement?.explicitMention === undefined &&
		engagement?.mentioned === true &&
		!slackBotRootThreadReply(engagement, origin) &&
		resolveChannelPolicy(origin, config)?.engagement !== "open"
	)
		return true;
	return origin.kind === "thread" && origin.platform !== "slack" && engagement?.replyTo?.fromSelf === true;
}

/**
 * A Slack reply under the persona's own root, where `mentioned` is set by membership. It
 * arrives on the thread origin, or on the channel origin from an older adapter (the form
 * `threadMuteKey` still maps to its thread); `replyTo.fromSelf` marks both.
 */
function slackBotRootThreadReply(engagement: EngagementContext, origin: Pick<OriginRef, "platform">): boolean {
	return origin.platform === "slack" && engagement.replyTo?.fromSelf === true;
}

/** The inbound-ledger surface the follow-up signal needs; narrowed so tests need no database. */
export interface ThreadEngagementStore {
	originTriggeredTurn(originKey: string): boolean;
	messageJoinedTurn(originKey: string, messageId: string): boolean;
}

/**
 * Durable evidence that the persona is already talking in THIS thread.
 *
 * Two shapes count, because a Slack thread is entered two different ways:
 * - a mention written inside the thread binds a trigger turn to the thread
 *   origin itself;
 * - a channel mention is answered INTO a new thread rooted at the triggering
 *   message, and that trigger belongs to the CHANNEL origin. A thread's
 *   conversation id is exactly that root's platform message id (`channel:ts`),
 *   so the root is looked up under the parent channel origin.
 *
 * Without the second shape the feature would miss the common case: the persona
 * opens a thread by answering a mention, and the next line in that thread is
 * refused because the thread origin itself had never been triggered (verified
 * live, 2026-09-17).
 *
 * The root counts whether it triggered its turn or was steered into one that
 * was already running: a mention sent while the persona is busy is a steer, and
 * refusing its thread left that user's first thread unanswered.
 */
export function threadFollowUpEngaged(
	origin: Pick<OriginRef, "platform" | "kind" | "conversationId" | "parentId">,
	threadOriginKey: string,
	store: ThreadEngagementStore,
): boolean {
	if (origin.kind !== "thread") return false;
	if (store.originTriggeredTurn(threadOriginKey)) return true;
	if (!origin.parentId) return false;
	const parentKey = originKey({
		platform: origin.platform,
		kind: "channel",
		conversationId: origin.parentId,
	});
	return store.messageJoinedTurn(parentKey, origin.conversationId);
}

/**
 * Per-origin bot budget: channel entry first, then the global default, then the
 * built-in. Only the rate limit has a built-in value; the consecutive-turn cap
 * is unlimited unless configured.
 */
export function resolveBotAudienceLimits(
	origin: Pick<OriginRef, "platform" | "conversationId" | "parentId">,
	config: GatewayConfig,
): BotAudienceLimits {
	const channel = resolveChannelPolicy(origin, config);
	const maxConsecutiveTurns = channel?.botAudienceMaxConsecutiveTurns ?? config.botAudience?.maxConsecutiveTurns;
	const maxTurnsPerWindow =
		channel?.botAudienceMaxTurnsPerWindow ??
		config.botAudience?.maxTurnsPerWindow ??
		DEFAULT_BOT_AUDIENCE_TURNS_PER_WINDOW;
	return {
		...(maxConsecutiveTurns === undefined ? {} : { maxConsecutiveTurns }),
		maxTurnsPerWindow,
	};
}

export function resolveChannelPolicy(
	origin: Pick<OriginRef, "platform" | "conversationId" | "parentId">,
	config: GatewayConfig,
) {
	const ids = [origin.conversationId, origin.parentId].filter((id): id is string => id !== undefined);
	for (const id of ids) {
		const namespaced = config.channels?.[`${origin.platform}:${id}`];
		if (namespaced) return namespaced;
		if (origin.platform === "discord") {
			const legacy = config.channels?.[id];
			if (legacy) return legacy;
		}
	}
	return undefined;
}

type PlatformOwnerConnection = {
	readonly platformOwnerIds?: readonly string[];
	readonly platformOwnerPlatform?: string;
};

type ClosedGateAuthority =
	| { readonly kind: "allowlist"; readonly ids: readonly string[] }
	| { readonly kind: "ownerTarget"; readonly platform: string; readonly id: string }
	| { readonly kind: "platformOwners"; readonly platform: string; readonly ids: readonly string[] }
	| { readonly kind: "none" };

/**
 * Single source of the closed gate's authorization identities, shared by the
 * live engagement decision and the auxiliary status-message safety decision so
 * the two cannot drift.
 */
function closedGateAuthority(
	config: GatewayConfig,
	connection: PlatformOwnerConnection | undefined,
	originPlatform: string | undefined,
): ClosedGateAuthority {
	const allowlist = config.mentionAllowlist;
	if (allowlist && allowlist.length > 0) return { kind: "allowlist", ids: allowlist };
	const owner = configuredOwner(config);
	if (owner === null) return { kind: "none" };
	if (owner !== undefined) {
		if (originPlatform !== undefined && originPlatform !== owner.platform) return { kind: "none" };
		return { kind: "ownerTarget", platform: owner.platform, id: owner.id };
	}
	const platform = connection?.platformOwnerPlatform;
	const ids = connection?.platformOwnerIds;
	if (platform === undefined || ids === undefined || ids.length === 0) return { kind: "none" };
	if (originPlatform === undefined || originPlatform !== platform) return { kind: "none" };
	return { kind: "platformOwners", platform, ids };
}

function closedAuthorAuthorized(
	authorId: string,
	config: GatewayConfig,
	connection?: PlatformOwnerConnection,
	origin?: Pick<OriginRef, "platform">,
): boolean {
	const authority = closedGateAuthority(config, connection, origin?.platform);
	switch (authority.kind) {
		case "allowlist":
			return authority.ids.includes(authorId);
		case "ownerTarget":
			return authority.id === authorId;
		case "platformOwners":
			return authority.ids.includes(authorId);
		case "none":
			return false;
	}
}

/**
 * Whether the closed gate can authorize a bot author. An allowlist entry is an
 * arbitrary operator id and may be a bot. A configured `ownerTarget` id is also
 * arbitrary and may be a sibling bot unless the adapter reported that same id
 * as a human application owner on its platform. Adapter-reported platform
 * application owners are human accounts, so the no-`ownerTarget` fallback
 * stays available to human owner installs.
 */
export function closedGateAuthorizesBots(
	config: GatewayConfig,
	connection?: PlatformOwnerConnection,
	origin?: Pick<OriginRef, "platform">,
): boolean {
	const authority = closedGateAuthority(config, connection, origin?.platform);
	switch (authority.kind) {
		case "allowlist":
			return true;
		case "platformOwners":
			return false;
		case "ownerTarget": {
			const knownHuman =
				connection?.platformOwnerPlatform === authority.platform &&
				connection.platformOwnerIds?.includes(authority.id) === true;
			return !knownHuman;
		}
		case "none":
			return false;
	}
}

/**
 * Whether an auxiliary bot-authored status message may be posted in `origin`.
 * Mirrors the live gateway engagement policy. Closed-gate authorization for any
 * bot (an allowlist id or an ownerTarget id not proven to be a human platform
 * owner) suppresses the post: an authorized bot can consume the status message
 * through thread follow-up, a native reply, or an explicit mention.
 */
export function statusMessageAllowedForOrigin(
	origin: Pick<OriginRef, "platform" | "kind" | "conversationId" | "parentId">,
	config: GatewayConfig,
	connection?: PlatformOwnerConnection,
): boolean {
	// DMs hold only this persona and its human peer; another bot cannot consume the
	// status message there, so closed-gate bot authorization does not apply.
	if (origin.kind === "dm") return true;
	return !channelPolicyAdmitsBotChatter(resolveChannelPolicy(origin, config), {
		closedGateAuthorizesBots: closedGateAuthorizesBots(config, connection, origin),
	});
}

/**
 * The operator-configured owner. A DM `ownerTarget` names it by `peerId`, a non-DM one by
 * `owner`; either is scoped to the target's platform. `null` means an ownerTarget is set
 * without an owner, which authorises nobody (fail closed); `undefined` means no ownerTarget,
 * so adapter-reported owners apply (#862, #901).
 */
export function configuredOwner(
	config: GatewayConfig,
): { readonly platform: string; readonly id: string } | null | undefined {
	const target = config.ownerTarget;
	if (target === undefined) return undefined;
	const id = target.origin.kind === "dm" ? (target.origin as { peerId?: string }).peerId : target.owner;
	return id === undefined ? null : { platform: target.origin.platform, id };
}

/**
 * Whether `authorId` is the owner. An ownerTarget replaces adapter-reported owners
 * entirely; without one, adapter owners count only on the platform that reported them.
 * `platform` is the author's platform when known.
 */
export function ownerIdMatches(
	authorId: string,
	config: GatewayConfig,
	connection?: { readonly platformOwnerIds?: readonly string[]; readonly platformOwnerPlatform?: string },
	platform?: string,
): boolean {
	const owner = configuredOwner(config);
	if (owner === null) return false;
	if (owner !== undefined) return authorId === owner.id && (platform === undefined || platform === owner.platform);
	if (connection === undefined || platform !== connection.platformOwnerPlatform) return false;
	return connection.platformOwnerIds?.includes(authorId) === true;
}

/**
 * Direct-message authorisation. Fails closed: an absent policy is `allowlist`,
 * and an absent or empty allowlist narrows to the owner rather than widening to
 * everyone. Unauthorised DMs are still recorded as unread context by the caller.
 */
function dmEngaged(
	engagement: EngagementContext | undefined,
	config: GatewayConfig,
	connection?: { readonly platformOwnerIds?: readonly string[]; readonly platformOwnerPlatform?: string },
	origin?: Pick<OriginRef, "platform">,
): boolean {
	const policy = config.dmPolicy ?? "allowlist";
	if (policy === "open") return true;
	const authorId = engagement?.authorId;
	if (authorId === undefined) return false;
	if (ownerIdMatches(authorId, config, connection, origin?.platform)) return true;
	if (policy === "owner-only") return false;
	const allowlist = config.mentionAllowlist;
	if (!allowlist || allowlist.length === 0) return false;
	return allowlist.includes(authorId);
}
