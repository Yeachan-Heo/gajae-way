/**
 * Continuing a turn that Claude's 5-hour usage limit cut off, once the limit
 * resets.
 *
 * The schedule is one durable record per conversation. When it is due it turns
 * into an internal follow-up turn in the same session, in one transaction, so a
 * resume is neither lost across a restart nor sent twice. The conversation still
 * holds what the cut-off turn did; nothing the user sent is submitted again.
 */

import type { UsageLimit } from "@gajae-gateway/subsession";
import type { Store } from "../store";

const PREFIX = "limit-resume:";
/** The only window worth waiting out unattended; a weekly limit can be days away. */
const RESUMABLE_WINDOW = "five_hour";
/** The reported reset is the instant usage frees up; resuming exactly then can still be refused. */
const RESET_MARGIN_MS = 60_000;
/** A reset further away than the window itself is not a five-hour reset. */
const MAX_WAIT_MS = 6 * 60 * 60 * 1000;
/** Resumes in a row without a message from a person, so a task that never ends cannot spend every window. */
export const MAX_LIMIT_RESUMES = 5;

export interface LimitResume {
	/** Where the cut-off turn was asked; the session binding does not always keep it. */
	readonly originRefJson: string;
	readonly sessionId: string;
	readonly epoch: number;
	readonly opRef: string;
	/** Which resume in a row this will be, from 1. */
	readonly attempt: number;
	readonly dueAtMs: number;
}

export function limitResumeKey(originKey: string): string {
	return `${PREFIX}${originKey}`;
}

/** Conversations with a pending resume, which may have nothing else for recovery to visit. */
export function limitResumeOrigins(database: Pick<Store, "core">): string[] {
	return database.core.metaKeysInRange(PREFIX, `${PREFIX}\uffff`).map((key) => key.slice(PREFIX.length));
}

export function parseLimitResume(raw: string | undefined): LimitResume | undefined {
	if (raw === undefined) return undefined;
	try {
		const value = JSON.parse(raw) as LimitResume | null;
		return value !== null &&
			typeof value.originRefJson === "string" &&
			typeof value.sessionId === "string" &&
			typeof value.opRef === "string" &&
			Number.isSafeInteger(value.epoch) &&
			Number.isSafeInteger(value.attempt) &&
			Number.isFinite(value.dueAtMs)
			? value
			: undefined;
	} catch {
		return undefined;
	}
}

/**
 * An `agent-run/` id: such rows run as their own turn instead of being steered
 * into another one, and their body reaches the model as written.
 */
export function limitResumeMessageId(resume: LimitResume): string {
	return `agent-run/${resume.sessionId}/limit-${resume.attempt}-${resume.opRef}`;
}

/** How many resumes in a row led to the turn `messageId` started; 0 for any other trigger. */
export function limitResumeAttempt(messageId: string): number {
	return Number(/^agent-run\/[^/]+\/limit-(\d+)-/.exec(messageId)?.[1] ?? 0);
}

/** When to resume after `limit`, or undefined when it should be left to a person. */
export function limitResumeDueAt(limit: UsageLimit | undefined, now: number): number | undefined {
	if (limit?.window !== RESUMABLE_WINDOW || limit.resetsAtMs - now > MAX_WAIT_MS) return undefined;
	return Math.max(limit.resetsAtMs, now) + RESET_MARGIN_MS;
}

/** `2027-01-02 19:11 UTC`: fixed for one limit, so repeats of the notice can be coalesced. */
export function describeReset(atMs: number): string {
	const at = new Date(atMs).toISOString();
	return `${at.slice(0, 10)} ${at.slice(11, 16)} UTC`;
}

/** `2h 20m (19:11 UTC)`: chat participants may be in any time zone, so the wait comes first. */
export function describeWait(atMs: number, now: number): string {
	const minutes = Math.max(1, Math.ceil((atMs - now) / 60_000));
	const hours = Math.floor(minutes / 60);
	const wait = [hours > 0 ? `${hours}h` : "", minutes % 60 > 0 ? `${minutes % 60}m` : ""].filter(Boolean).join(" ");
	const at = new Date(atMs).toISOString();
	return `${wait} (${minutes >= 24 * 60 ? `${at.slice(0, 10)} ` : ""}${at.slice(11, 16)} UTC)`;
}
