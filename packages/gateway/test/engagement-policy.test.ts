import { expect, test } from "bun:test";
import { channelPolicyAdmitsBotChatter } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { closedGateAuthorizesBots, decideEngagement, statusMessageAllowedForOrigin } from "../src/engagement/policy";

const config: GatewayConfig = {
	schemaVersion: 1,
	home: "/tmp/home",
	gjc: { agentDir: "/tmp/home/agent" },
	configPath: "/tmp/home/config.json",
	socketPath: "/tmp/home/gateway.sock",
	dbPath: "/tmp/home/gateway.db",
	logVerbosity: "info",
};
const engagement = { mentioned: false, group: true, authorId: "author" };
test("loopback engages while unmentioned groups and unauthorised DMs decline", () => {
	// A DM from nobody in particular is no longer a free turn: with no owner and
	// no allowlist configured, the DM path fails closed.
	expect(decideEngagement({ platform: "discord", kind: "dm", conversationId: "dm" }, undefined, config)).toEqual({
		engaged: false,
		botAudienceAdmission: false,
	});
	expect(
		decideEngagement({ platform: "loopback", kind: "loopback", conversationId: "loopback" }, undefined, config),
	).toEqual({ engaged: true, botAudienceAdmission: false });
	expect(
		decideEngagement({ platform: "discord", kind: "channel", conversationId: "channel" }, engagement, config),
	).toEqual({ engaged: false, botAudienceAdmission: false });
});
test("contextOnly is recorded but never opens a turn, on every surface", () => {
	const open = { ...config, channels: { channel: { engagement: "open" as const } } };
	const owner = { mentioned: true, group: true, authorId: "owner-1", contextOnly: true };
	// Would otherwise engage: open channel, owner, mentioned.
	expect(decideEngagement({ platform: "discord", kind: "channel", conversationId: "channel" }, owner, open)).toEqual({
		engaged: false,
		botAudienceAdmission: false,
	});
	// DMs too - the DM gate normally admits the owner unconditionally.
	expect(
		decideEngagement({ platform: "discord", kind: "dm", conversationId: "d1" }, { ...owner, group: false }, config)
			.engaged,
	).toBe(false);
	// And loopback, which is otherwise always engaged.
	expect(
		decideEngagement({ platform: "loopback", kind: "loopback", conversationId: "loopback" }, owner, config).engaged,
	).toBe(false);
});

test("per-channel open override engages group messages", () => {
	expect(
		decideEngagement({ platform: "discord", kind: "channel", conversationId: "channel" }, engagement, {
			...config,
			channels: { channel: { engagement: "open" } },
		}),
	).toEqual({ engaged: true, botAudienceAdmission: false });
});

test("mention allowlist gates group mention commands and DMs but never open channels", () => {
	const base = {
		schemaVersion: 1 as const,
		home: "/tmp/x",
		configPath: "/tmp/x/config.json",
		socketPath: "/tmp/x/s",
		dbPath: "/tmp/x/db",
		logVerbosity: "info" as const,
		mentionAllowlist: ["owner-1"],
	};
	const channel = { platform: "discord", kind: "channel", conversationId: "c1" } as const;
	const allowed = { mentioned: true, group: true, authorId: "owner-1" };
	const stranger = { mentioned: true, group: true, authorId: "intruder-9" };
	expect(decideEngagement(channel, allowed, base as never).engaged).toBe(true);
	expect(decideEngagement(channel, stranger, base as never).engaged).toBe(false);
	// Open channels are rooms the persona inhabits: allowlist does not gate listening.
	const open = { ...base, channels: { c1: { engagement: "open" as const } } };
	expect(
		decideEngagement(channel, { mentioned: false, group: true, authorId: "intruder-9" }, open as never).engaged,
	).toBe(true);
	// DMs are authorised like anything else: allowlisted in, stranger out.
	const dm = { platform: "discord", kind: "dm", conversationId: "d1", peerId: "p" } as const;
	expect(decideEngagement(dm, stranger, base as never).engaged).toBe(false);
	expect(decideEngagement(dm, { mentioned: false, group: false, authorId: "owner-1" }, base as never).engaged).toBe(
		true,
	);
});

test("audience-only policies use the closed default and do not admit bot chatter", () => {
	for (const audience of ["all", "bot-only"] as const) {
		expect(channelPolicyAdmitsBotChatter({ audience })).toBe(false);
		expect(channelPolicyAdmitsBotChatter({ engagement: "closed", audience })).toBe(false);
		expect(channelPolicyAdmitsBotChatter({ engagement: "open", audience })).toBe(true);
		const cfg = { ...config, channels: { channel: { audience } } };
		expect(
			decideEngagement({ platform: "discord", kind: "channel", conversationId: "channel" }, engagement, cfg),
		).toEqual({ engaged: false, botAudienceAdmission: false });
	}
	expect(channelPolicyAdmitsBotChatter(undefined)).toBe(false);
});

test("bot authors never get the open-channel free pass; a bot mention still engages", () => {
	const base = {
		schemaVersion: 1 as const,
		home: "/tmp/x",
		configPath: "/tmp/x/config.json",
		socketPath: "/tmp/x/s",
		dbPath: "/tmp/x/db",
		logVerbosity: "info" as const,
		mentionAllowlist: ["owner-1", "sibling-bot"],
	};
	const channel = { platform: "discord", kind: "channel", conversationId: "c1" } as const;
	const open = { ...base, channels: { c1: { engagement: "open" as const } } };
	// Sibling-bot chatter (progress spam, replies to each other) must not burn turns.
	expect(
		decideEngagement(
			channel,
			{ mentioned: false, group: true, authorId: "sibling-bot", authorIsBot: true },
			open as never,
		).engaged,
	).toBe(false);
	// A bot that explicitly mentions us gets a turn through the normal allowlisted mention path.
	expect(
		decideEngagement(
			channel,
			{ mentioned: true, group: true, authorId: "sibling-bot", authorIsBot: true },
			open as never,
		).engaged,
	).toBe(true);
	// An unlisted bot mention stays context, never a turn.
	expect(
		decideEngagement(channel, { mentioned: true, group: true, authorId: "rogue-bot", authorIsBot: true }, open as never)
			.engaged,
	).toBe(false);
	// Humans keep the open-channel free pass.
	expect(decideEngagement(channel, { mentioned: false, group: true, authorId: "human-2" }, open as never).engaged).toBe(
		true,
	);
});

test("closed-gate authorized bots suppress auxiliary status messages in threads and non-thread replies", () => {
	const thread = { platform: "discord" as const, kind: "thread" as const, conversationId: "T1", parentId: "C1" };
	const channel = { platform: "discord" as const, kind: "channel" as const, conversationId: "C1" };
	const base: GatewayConfig = {
		...config,
		mentionAllowlist: ["owner-1", "sibling-bot"],
		channels: { C1: { engagement: "closed" } },
	};
	// The persona is answering in the established thread: an allowlisted bot reply
	// is addressed by thread follow-up and authorized by the closed gate.
	expect(
		decideEngagement(thread, { mentioned: false, group: true, authorId: "sibling-bot", authorIsBot: true }, base, true)
			.engaged,
	).toBe(true);
	// In a non-thread channel the same sibling bot can reply to our status message;
	// the adapter marks replyTo.fromSelf as mentioned, so it is admitted too.
	expect(
		decideEngagement(
			channel,
			{
				mentioned: true,
				group: true,
				authorId: "sibling-bot",
				authorIsBot: true,
				replyTo: { messageId: "status-1", fromSelf: true },
			},
			base,
		).engaged,
	).toBe(true);
	expect(
		decideEngagement(thread, { mentioned: false, group: true, authorId: "stranger-bot", authorIsBot: true }, base, true)
			.engaged,
	).toBe(false);
	expect(closedGateAuthorizesBots(base)).toBe(true);
	expect(statusMessageAllowedForOrigin(thread, base)).toBe(false);
	expect(statusMessageAllowedForOrigin(channel, base)).toBe(false);
	expect(
		channelPolicyAdmitsBotChatter(
			{ engagement: "closed", audience: "all" },
			{
				closedGateAuthorizesBots: true,
			},
		),
	).toBe(true);
	// Authorization alone is enough: an allowlisted bot can also mention/reply to
	// the status message outside thread follow-up.
	expect(
		channelPolicyAdmitsBotChatter(
			{ engagement: "closed" },
			{
				closedGateAuthorizesBots: true,
			},
		),
	).toBe(true);
	expect(
		channelPolicyAdmitsBotChatter(
			{ engagement: "open" },
			{
				closedGateAuthorizesBots: true,
			},
		),
	).toBe(true);
	expect(
		channelPolicyAdmitsBotChatter(
			{ engagement: "open", audience: "human-only" },
			{
				closedGateAuthorizesBots: true,
			},
		),
	).toBe(false);
	// No authorized bot (empty allowlist) leaves closed/thread rooms safe.
	expect(statusMessageAllowedForOrigin(thread, { ...base, mentionAllowlist: [] })).toBe(true);
	expect(statusMessageAllowedForOrigin(channel, { ...base, mentionAllowlist: [] })).toBe(true);
	// Human-only widened audiences exclude bots even when an allowlist is set.
	expect(
		statusMessageAllowedForOrigin(thread, {
			...base,
			channels: { C1: { engagement: "open", audience: "human-only" } },
		}),
	).toBe(true);
	// DMs cannot contain a sibling bot consumer even with a global allowlist.
	expect(statusMessageAllowedForOrigin({ platform: "discord", kind: "dm", conversationId: "D1" }, base)).toBe(true);
});

test("closed-gate ownerTarget bot authorization suppresses status unless the owner is a known human platform owner", () => {
	const channel = { platform: "discord" as const, kind: "channel" as const, conversationId: "C1" };
	const ownerTarget = (peerId: string, platform: "discord" | "slack" = "discord"): GatewayConfig => ({
		...config,
		mentionAllowlist: [],
		channels: { C1: { engagement: "closed" } },
		ownerTarget: {
			origin: { platform, kind: "dm", conversationId: "dm-owner", peerId },
		},
	});
	const botOwner = ownerTarget("sibling-bot");
	// The real closed gate admits a bot owner replying to the status message.
	expect(
		decideEngagement(
			channel,
			{
				mentioned: true,
				group: true,
				authorId: "sibling-bot",
				authorIsBot: true,
				replyTo: { messageId: "status-1", fromSelf: true },
			},
			botOwner,
		).engaged,
	).toBe(true);
	// A configured ownerTarget id is not proven human, so status stays suppressed.
	expect(closedGateAuthorizesBots(botOwner)).toBe(true);
	expect(statusMessageAllowedForOrigin(channel, botOwner)).toBe(false);
	// A normal owner-configured install stays eligible when the adapter reported
	// that same ownerTarget id as a human platform application owner.
	const connection = { platformOwnerIds: ["owner-1"], platformOwnerPlatform: "discord" };
	const humanOwner = ownerTarget("owner-1");
	expect(closedGateAuthorizesBots(humanOwner, connection, channel)).toBe(false);
	expect(statusMessageAllowedForOrigin(channel, humanOwner, connection)).toBe(true);
	// A different configured ownerTarget remains unproven even with owners reported.
	expect(closedGateAuthorizesBots(botOwner, connection, channel)).toBe(true);
	expect(statusMessageAllowedForOrigin(channel, botOwner, connection)).toBe(false);
	// An ownerTarget on another platform cannot authorize this room at all.
	expect(closedGateAuthorizesBots(ownerTarget("sibling-bot", "slack"), connection, channel)).toBe(false);
	expect(statusMessageAllowedForOrigin(channel, ownerTarget("sibling-bot", "slack"), connection)).toBe(true);
});
