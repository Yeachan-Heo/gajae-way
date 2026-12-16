export interface SlackUserLike {
	readonly id: string;
	readonly name?: string | null;
	readonly real_name?: string | null;
	readonly is_bot?: boolean;
	readonly profile?: { readonly display_name?: string | null; readonly real_name?: string | null } | null;
	/** Multi-channel guest (is_restricted) or single-channel guest (is_ultra_restricted). */
	readonly is_restricted?: boolean;
	readonly is_ultra_restricted?: boolean;
	/** Slack Connect external user. */
	readonly is_stranger?: boolean;
}

export interface SlackConversationLike {
	readonly id: string;
	readonly name?: string | null;
	readonly is_im?: boolean;
	readonly is_mpim?: boolean;
}

/**
 * How far the gateway can trust a message author. Single- and multi-channel guests
 * (`is_restricted`, `is_ultra_restricted`) and Slack Connect strangers are guests; an
 * author whose users.info lookup failed is unverified, and the gateway's
 * `slack.guestPolicy.failClosed` decides whether that counts as a guest.
 */
export function slackAuthorTrust(user: SlackUserLike | undefined): "member" | "guest" | "unverified" {
	if (user === undefined) return "unverified";
	return user.is_restricted || user.is_ultra_restricted || user.is_stranger ? "guest" : "member";
}

/** Blank profile fields mean unset, not a name that should hide a useful fallback. */
export function resolveSlackDisplayName(user: SlackUserLike | undefined): string | undefined {
	return [user?.profile?.display_name, user?.profile?.real_name, user?.real_name, user?.name].find(
		(name): name is string => typeof name === "string" && name.trim() !== "",
	);
}

/** Trust classification TTL: 1 hour. Bounded refresh ensures guest status changes are picked up. */
const TRUST_TTL_MS = 3600_000;

type Entry = {
	readonly value: SlackUserLike | SlackConversationLike | undefined;
	readonly expires: number;
	readonly trustExpires?: number; // When trust classification was last validated (user entries only).
};

/** A shared LRU bounds both caches; negative entries expire so transient API failures recover. */
export class SlackDirectory {
	private readonly entries = new Map<string, Entry>();
	private readonly pending = new Map<string, Promise<SlackUserLike | SlackConversationLike | undefined>>();

	constructor(
		private readonly api: {
			usersInfo(user: string): Promise<SlackUserLike>;
			conversationsInfo(channel: string): Promise<SlackConversationLike>;
		},
		private readonly capacity = 512,
		private readonly now: () => number = Date.now,
	) {
		if (!Number.isInteger(capacity) || capacity < 1)
			throw new Error("Slack directory capacity must be a positive integer");
	}

	user(id: string): Promise<SlackUserLike | undefined> {
		const key = `user:${id}`;
		// Check if trust TTL has expired; if so, force a fresh fetch to pick up status changes.
		const cached = this.entries.get(key);
		if (cached && cached.trustExpires !== undefined && cached.trustExpires <= this.now()) {
			this.entries.delete(key);
			this.pending.delete(key);
		}
		return this.load(key, () => this.api.usersInfo(id)) as Promise<SlackUserLike | undefined>;
	}

	conversation(id: string): Promise<SlackConversationLike | undefined> {
		return this.load(`channel:${id}`, () => this.api.conversationsInfo(id)) as Promise<
			SlackConversationLike | undefined
		>;
	}

	userName(id: string): string | undefined {
		return resolveSlackDisplayName(this.get(`user:${id}`)?.value as SlackUserLike | undefined);
	}

	userHandle(id: string): string | undefined {
		return (this.get(`user:${id}`)?.value as SlackUserLike | undefined)?.name ?? undefined;
	}

	/** Cached Slack bot flag for a user; undefined only while the user has no resolved cache entry. */
	isBot(id: string): boolean | undefined {
		const user = this.get(`user:${id}`)?.value as SlackUserLike | undefined;
		return user === undefined ? undefined : user.is_bot === true;
	}

	/** Forget a cached (including negative) user entry so a reaction retry can look it up again. */
	forgetUser(id: string): void {
		const key = `user:${id}`;
		this.entries.delete(key);
		this.pending.delete(key);
	}

	channelName(id: string): string | undefined {
		const channel = this.get(`channel:${id}`)?.value as SlackConversationLike | undefined;
		if (id.startsWith("D") || channel?.is_im) return undefined;
		return channel?.name?.trim() ? channel.name : undefined;
	}

	prime(user: SlackUserLike): void {
		this.set(`user:${user.id}`, {
			value: user,
			expires: Number.POSITIVE_INFINITY,
			trustExpires: this.now() + TRUST_TTL_MS,
		});
	}

	/** Every user currently cached (positive entries only), for reverse name lookup. */
	*knownUsers(): Iterable<SlackUserLike> {
		const now = this.now();
		for (const [key, entry] of this.entries) {
			if (!key.startsWith("user:") || entry.value === undefined || entry.expires <= now) continue;
			yield entry.value as SlackUserLike;
		}
	}

	private get(key: string): Entry | undefined {
		const entry = this.entries.get(key);
		if (!entry) return undefined;
		this.entries.delete(key);
		if (entry.expires <= this.now()) return undefined;
		this.entries.set(key, entry);
		return entry;
	}

	private set(key: string, entry: Entry): void {
		this.entries.delete(key);
		this.entries.set(key, entry);
		while (this.entries.size > this.capacity) this.entries.delete(this.entries.keys().next().value as string);
	}

	private async load(
		key: string,
		fetcher: () => Promise<SlackUserLike | SlackConversationLike>,
	): Promise<SlackUserLike | SlackConversationLike | undefined> {
		const cached = this.get(key);
		if (cached) return cached.value;
		const pending = this.pending.get(key);
		if (pending) return pending;
		const request = Promise.resolve()
			.then(fetcher)
			.catch(() => undefined)
			.then((value) => {
				// A payload primed during an in-flight request is fresher than its result.
				const primed = this.get(key);
				if (primed) return primed.value;
				// Set trust expiry for user entries (key starts with "user:") to bound trust classification freshness.
				const trustExpires = key.startsWith("user:") && value !== undefined ? this.now() + TRUST_TTL_MS : undefined;
				this.set(key, {
					value,
					expires: value === undefined ? this.now() + 60_000 : Number.POSITIVE_INFINITY,
					trustExpires,
				});
				return value;
			})
			.finally(() => this.pending.delete(key));
		this.pending.set(key, request);
		return request;
	}
}
