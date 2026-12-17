import type { SessionPort } from "./session-port";

/**
 * Whether the session host still has background work (async `task` / `bash`)
 * that can outlive a completed turn and continue the session on its own.
 * `unknown` means the host could not answer the probe, not proof of work.
 */
export type BackgroundWorkState = "active" | "inactive" | "unknown";

export interface TerminalTextNoticeFacts {
	/** The turn was triggered by an internal lane report, not a human message. */
	readonly internalTrigger: boolean;
	readonly backgroundWork: BackgroundWorkState;
}

/**
 * Public notice policy for a terminal operation whose result text could not be
 * recovered. The operation-level recovery decision is independent of what a
 * conversation should be told: an internal lane report has no user request to
 * resend, and while awaited background work is active its continuation may
 * still produce the answer.
 */
export function terminalTextUnavailableMessageId(facts: TerminalTextNoticeFacts): string {
	if (facts.backgroundWork === "active") return "turn.completed.text_unrecoverable_background";
	if (facts.internalTrigger) return "turn.completed.text_unrecoverable_internal";
	return "turn.completed.text_unrecoverable";
}

export interface FailureNoticePolicy {
	readonly internalTrigger?: boolean;
	readonly backgroundWork?: BackgroundWorkState;
	/**
	 * Whether the failure came from a message a person sent. Internal reports
	 * never ask the conversation to resend them.
	 */
}

/** Reads the host's live background-job state; unavailable is not proof of work. */
export async function probeBackgroundWork(
	port: Pick<SessionPort, "runningJobs">,
	input: { readonly sessionId: string; readonly repo: string },
): Promise<BackgroundWorkState> {
	if (!port.runningJobs) return "inactive";
	try {
		const jobs = await port.runningJobs(input);
		return jobs.length > 0 ? "active" : "inactive";
	} catch {
		return "unknown";
	}
}
