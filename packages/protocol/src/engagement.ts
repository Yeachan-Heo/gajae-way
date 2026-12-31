export const ENGAGEMENT_MODES = ["open", "mention-open", "closed"] as const;
export type EngagementMode = (typeof ENGAGEMENT_MODES)[number];

export const ENGAGEMENT_AUDIENCES = ["all", "human-only", "bot-only"] as const;
export type EngagementAudience = (typeof ENGAGEMENT_AUDIENCES)[number];

/** Per-channel engagement policy shared by gateway and platform adapters. */
export interface ChannelEngagementPolicy {
	/** Unset remains the safe `closed` gateway default. */
	readonly engagement?: EngagementMode;
	/** Unset preserves historical `open` behavior: humans use the mode, bots use the closed gate. */
	readonly audience?: EngagementAudience;
}

export interface ChannelEngagementInput {
	readonly policy?: ChannelEngagementPolicy;
	readonly authorIsBot: boolean;
	/** A real platform mention or a native reply addressed to this bot/session. */
	readonly addressed: boolean;
	/** Existing owner/allowlist authorization used by the closed gate. */
	readonly authorized: boolean;
}

export interface ChannelEngagementDecision {
	readonly engaged: boolean;
	/** True only when a bot was admitted by an explicitly widened audience rather than the closed gate. */
	readonly botAudienceAdmission: boolean;
}

/** Room context needed to evaluate bot-authored trigger admission beyond the policy itself. */
export interface ChannelBotChatterContext {
	/**
	 * True when the closed gate can authorize a bot author (for example a
	 * non-empty mention allowlist whose ids may include bot accounts). The
	 * gateway evaluates this against its live config; platform owners are human
	 * accounts and do not open the closed gate to bots.
	 */
	readonly closedGateAuthorizesBots?: boolean;
}

/**
 * True when a channel policy admits bot-authored messages as turns, either by
 * an explicitly widened audience or through the closed gate. Adapters that post
 * auxiliary bot-authored messages (such as a Discord working status message)
 * must suppress them in those rooms so other bots cannot read the auxiliary
 * message as conversational input.
 *
 * A `closed` policy (or an omitted audience, where bots fall back to the closed
 * gate) ignores audience widening: a bot passes only when addressed AND
 * authorized. An established thread makes every follow-up addressed, and a
 * native reply to the status message is also addressed, so any bot the closed
 * gate can authorize may consume the auxiliary message as a trigger; callers
 * provide `closedGateAuthorizesBots` to suppress it.
 */
export function channelPolicyAdmitsBotChatter(
	policy: ChannelEngagementPolicy | undefined,
	context?: ChannelBotChatterContext,
): boolean {
	const mode = policy?.engagement ?? "closed";
	if (mode !== "closed") {
		const audience = policy?.audience;
		if (audience === "all" || audience === "bot-only") return true;
		if (audience === "human-only") return false;
	}
	// Closed mode ignores audience, and an omitted audience sends bots through
	// the closed gate. An authorized bot can address the auxiliary message
	// (thread follow-up, native reply, or mention), so authorization is enough.
	return context?.closedGateAuthorizesBots === true;
}

/**
 * Canonical channel policy evaluation.
 *
 * An explicit `human-only`/`bot-only` audience is a strict exclusion filter:
 * authors outside the audience are declined, never routed to the closed gate.
 * An omitted audience preserves legacy behavior: humans use the mode while
 * bots fall back to the closed mention-and-allowlist gate. `closed` always
 * ignores audience and uses the closed gate for every author.
 */
export function evaluateChannelEngagement(input: ChannelEngagementInput): ChannelEngagementDecision {
	const mode = input.policy?.engagement ?? "closed";
	const audience = input.policy?.audience;
	if (mode === "closed") {
		return { engaged: input.addressed && input.authorized, botAudienceAdmission: false };
	}
	if (audience === "bot-only" || audience === "human-only") {
		const audienceMatches = audience === "bot-only" ? input.authorIsBot : !input.authorIsBot;
		if (!audienceMatches) return { engaged: false, botAudienceAdmission: false };
		const engaged = mode === "open" || input.addressed;
		return { engaged, botAudienceAdmission: engaged && input.authorIsBot };
	}
	if (audience === "all") {
		const engaged = mode === "open" || input.addressed;
		return { engaged, botAudienceAdmission: engaged && input.authorIsBot };
	}
	// No explicit audience: humans use the mode, bots use the closed gate.
	if (input.authorIsBot) {
		return { engaged: input.addressed && input.authorized, botAudienceAdmission: false };
	}
	return { engaged: mode === "open" || input.addressed, botAudienceAdmission: false };
}
