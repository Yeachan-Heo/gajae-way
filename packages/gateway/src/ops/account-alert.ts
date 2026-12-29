import { type ChatMessagePayload, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { GjcRuntimeError } from "../orchestrator/rebind";
import type { SupportedLocale } from "../server/localization";
import type { Store } from "../store";

/**
 * Tells the owner when the bot's own AI account stops working. The model cannot
 * report that itself, and every conversation fails with it, so the gateway sends
 * a fixed message once per incident and another when a turn succeeds again.
 */

const STATE_KEY = "model_account_alert";
/** A shorter provider wait resolves itself before anyone could act on a message. */
const LIMIT_MIN_WAIT_MS = 10 * 60_000;
/** An unresolved incident is repeated this often. */
const REMIND_MS = 24 * 60 * 60_000;
/** Conversations on different models can fail and succeed alternately; this bounds the messages. */
const REOPEN_MS = 60 * 60_000;

const SIGN_IN_CODES = new Set(["token_expired", "authentication_error", "invalid_api_key", "invalid_token"]);
const LIMIT_CODES = new Set(["usage_limit_reached", "insufficient_quota", "quota_exhausted"]);

export interface AccountProblem {
	readonly kind: "sign_in" | "limit";
	/** When the provider said the limit resets. */
	readonly retryAt?: string;
}

/** Only failures the owner has to act on; everything else has its own handling. */
export function accountProblem(error: unknown, nowMs: number): AccountProblem | undefined {
	if (!(error instanceof GjcRuntimeError)) return undefined;
	const providerCode = error.providerCode?.toLowerCase() ?? "";
	if (error.code === "provider_auth_failed" || SIGN_IN_CODES.has(providerCode)) return { kind: "sign_in" };
	const retryAtMs = error.retryAt === undefined ? undefined : Date.parse(error.retryAt);
	const waitMs = retryAtMs === undefined ? undefined : retryAtMs - nowMs;
	const retryAt = waitMs !== undefined && waitMs > 0 ? { retryAt: error.retryAt } : {};
	const usageLimit = error.code === "provider_quota_exhausted" || LIMIT_CODES.has(providerCode);
	if (error.code === "provider_rate_limited") {
		// A known short wait resolves itself, even when the provider labels it a usage limit.
		if (waitMs !== undefined && waitMs < LIMIT_MIN_WAIT_MS) return undefined;
		// A bare short rate limit without a usage-limit code is about this request, not the account.
		if (waitMs === undefined && !usageLimit) return undefined;
		return { kind: "limit", ...retryAt };
	}
	if (usageLimit) return { kind: "limit", ...retryAt };
	return undefined;
}

type ProblemKind = AccountProblem["kind"];

interface KindAlertState {
	readonly alertedAtMs: number;
	readonly open: boolean;
}

interface AlertState {
	readonly kinds: Partial<Record<ProblemKind, KindAlertState>>;
}

export interface AccountAlerterOptions {
	readonly database: Store;
	readonly owner: () => OriginRef | undefined;
	readonly locale: (ownerKey: string) => SupportedLocale;
	readonly render: (messageId: string, locale: SupportedLocale, vars?: Record<string, string>) => string;
	readonly deliver: (owner: OriginRef, text: string) => ChatMessagePayload | undefined;
	readonly now?: () => number;
	readonly log?: (line: string) => void;
}

export class AccountAlerter {
	readonly #options: AccountAlerterOptions;
	readonly #now: () => number;

	constructor(options: AccountAlerterOptions) {
		this.#options = options;
		this.#now = options.now ?? Date.now;
	}

	failed(error: unknown, failedOriginKey: string): void {
		const now = this.#now();
		const problem = accountProblem(error, now);
		if (!problem) return;
		const owner = this.#options.owner();
		if (!owner) {
			this.#log(`model_account_problem kind=${problem.kind} owner=unconfigured`);
			return;
		}
		const ownerKey = originKey(owner);
		// The owner's own conversation already got the failure notice with the same remedy.
		if (failedOriginKey === ownerKey) return;
		const state = this.#state();
		const prior = state?.kinds[problem.kind];
		if (prior && now - prior.alertedAtMs < (prior.open ? REMIND_MS : REOPEN_MS)) return;
		const locale = this.#options.locale(ownerKey);
		const reset = problem.retryAt
			? this.#options.render("account.limit.reset", locale, {
					at: new Date(problem.retryAt).toLocaleString(locale === "ko" ? "ko-KR" : "en-US", {
						dateStyle: "medium",
						timeStyle: "short",
					}),
				})
			: "";
		if (!this.#options.deliver(owner, this.#options.render(`account.${problem.kind}`, locale, { reset }))) return;
		this.#save({
			kinds: { ...(state?.kinds ?? {}), [problem.kind]: { alertedAtMs: now, open: true } },
		});
		this.#log(`model_account_alerted kind=${problem.kind}`);
	}

	succeeded(): void {
		const state = this.#state();
		if (!state) return;
		const openKinds = (Object.keys(state.kinds) as ProblemKind[]).filter((kind) => state.kinds[kind]?.open);
		if (openKinds.length === 0) return;
		const kinds: Partial<Record<ProblemKind, KindAlertState>> = {};
		for (const kind of Object.keys(state.kinds) as ProblemKind[]) {
			const value = state.kinds[kind];
			if (value) kinds[kind] = value.open ? { ...value, open: false } : value;
		}
		this.#save({ kinds });
		const owner = this.#options.owner();
		if (owner)
			this.#options.deliver(owner, this.#options.render("account.recovered", this.#options.locale(originKey(owner))));
		this.#log(`model_account_recovered kind=${openKinds.join(",")}`);
	}

	#state(): AlertState | undefined {
		const raw = this.#options.database.core.metaGet(STATE_KEY);
		if (raw === undefined) return undefined;
		try {
			const parsed = JSON.parse(raw) as { kinds?: unknown };
			if (typeof parsed !== "object" || parsed === null || typeof parsed.kinds !== "object" || parsed.kinds === null)
				return undefined;
			const stored = parsed.kinds as Record<string, unknown>;
			const kinds: Partial<Record<ProblemKind, KindAlertState>> = {};
			for (const kind of ["sign_in", "limit"] as const) {
				const value = stored[kind];
				if (typeof value !== "object" || value === null) continue;
				const record = value as Record<string, unknown>;
				if (typeof record.alertedAtMs !== "number" || typeof record.open !== "boolean") continue;
				kinds[kind] = { alertedAtMs: record.alertedAtMs, open: record.open };
			}
			return { kinds };
		} catch {
			return undefined;
		}
	}

	#save(state: AlertState): void {
		this.#options.database.core.metaSet(STATE_KEY, JSON.stringify(state));
	}

	#log(line: string): void {
		(this.#options.log ?? console.warn)(line);
	}
}
