import { type EngagementContext, type OriginRef, REACTION_ALLOWLIST, type ReactionRef } from "@gajae-gateway/protocol";
import { SlackApiError } from "./api";
import { slackMessageId, slackMessageOrigin } from "./origin";

/**
 * Slack's own short names, exactly as `reactions.add` accepts and `reaction_added`
 * reports them. Aliases other chat apps use (`rofl`) are not Slack names and are
 * refused with `invalid_name`.
 */
export const SLACK_REACTION_NAMES: Readonly<Record<string, string>> = {
	thumbsup: "+1",
	thumbsdown: "-1",
	check: "white_check_mark",
	cross: "x",
	eyes: "eyes",
	pray: "pray",
	fire: "fire",
	tada: "tada",
	laugh: "rolling_on_the_floor_laughing",
	heart: "heart",
	thinking: "thinking_face",
	salute: "saluting_face",
	lobster: "lobster",
};

const reverseNames = new Map(
	REACTION_ALLOWLIST.map(({ name, unicode }) => [SLACK_REACTION_NAMES[name], { emoji: unicode, emojiName: name }]),
);

// Slack emoji naming rules: lowercase/digits/_/-/'+, 2-80 chars
const SLACK_CUSTOM_EMOJI_NAME = /^[a-z0-9_\-'+]{2,80}$/;

export function slackReactionFor(reaction: Pick<ReactionRef, "emojiName">): string {
	const name = Object.hasOwn(SLACK_REACTION_NAMES, reaction.emojiName)
		? SLACK_REACTION_NAMES[reaction.emojiName]
		: reaction.emojiName;
	// Try the allowlist first, then try the custom emoji name directly.
	// Custom emoji names must match Slack naming rules; if they don't, it's a protocol error.
	// Slack will return invalid_name if the custom emoji doesn't exist in the workspace,
	// but we reject names that don't match the rules without calling Slack.
	if (!name) throw new SlackApiError(0, "invalid_name", `Slack has no reaction name for ${reaction.emojiName}`);
	if (name !== SLACK_REACTION_NAMES[reaction.emojiName] && !SLACK_CUSTOM_EMOJI_NAME.test(name)) {
		throw new SlackApiError(0, "invalid_name", `Custom emoji '${name}' does not match Slack naming rules`);
	}
	return name;
}

export function reactionFromSlackName(
	name: string,
): { readonly emoji: string; readonly emojiName: string } | undefined {
	const base = name.replace(/::skin-tone-\d+$/, "");
	const mapped = reverseNames.get(base === "thumbsup" ? "+1" : base === "thumbsdown" ? "-1" : base);
	if (mapped) return mapped;

	// Custom emoji have no portable Unicode spelling. Use the same explicit form
	// as Discord so the persona cannot echo `:name:` as literal message text.
	const customName = `custom:${base}`;
	return { emoji: customName, emojiName: customName };
}

export interface SlackReactionEvent {
	readonly type: "reaction_added" | "reaction_removed";
	readonly user: string;
	readonly reaction: string;
	readonly item: { readonly type: string; readonly channel: string; readonly ts: string };
	readonly item_user?: string;
	readonly event_ts: string;
}

export interface SlackReactionDescription {
	readonly origin: OriginRef;
	readonly targetMessageId: string;
	readonly emoji: string;
	readonly action: "add" | "remove";
	readonly engagement: EngagementContext;
}

export function describeSlackReaction(
	event: SlackReactionEvent,
	botUserId: string,
	names?: {
		userName(id: string): string | undefined;
		channelName(id: string): string | undefined;
		isBot?(id: string): boolean | undefined;
	},
	knownOrigin?: (messageId: string) => OriginRef | undefined,
): SlackReactionDescription | undefined {
	if (event.item.type !== "message" || event.user === botUserId || !event.item.channel || !event.item.ts)
		return undefined;
	const targetMessageId = slackMessageId(event.item.channel, event.item.ts);
	// Slack reactions carry no thread_ts. A reaction follows the session its target message
	// was routed to or posted from when that is known; otherwise it resolves to the channel.
	const known = knownOrigin?.(targetMessageId);
	const origin = known ?? slackMessageOrigin({ channel: event.item.channel, user: event.user });
	const authorName = names?.userName(event.user);
	const channelLabel = names?.channelName(event.item.channel);
	const authorIsBot = names?.isBot?.(event.user) === true;
	return {
		origin,
		targetMessageId,
		emoji: reactionFromSlackName(event.reaction)?.emoji ?? `:${event.reaction}:`,
		action: event.type === "reaction_added" ? "add" : "remove",
		engagement: {
			mentioned: false,
			group: origin.kind !== "dm",
			authorId: event.user,
			...(authorIsBot ? { authorIsBot: true } : {}),
			...(authorName ? { authorName } : {}),
			...(channelLabel ? { channelLabel } : {}),
		},
	};
}
