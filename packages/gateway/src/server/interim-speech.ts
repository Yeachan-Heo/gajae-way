/**
 * Mid-work speech gate (issue #71, issue #914).
 *
 * A long agentic turn streams one assistant message per model step. The design
 * is to suppress work narration mid-turn and deliver only responsive messages
 * — assistant text that answers a human steer injected during the turn. This
 * keeps the chat interface focused on exchange rather than work logs.
 *
 * DESIGN INTENT: mid-work speech is delivered ONLY when it answers a steer
 * echoed in frame.steerEcho. The gateway tracks steers and delivers exactly
 * the next conversational reply after each steer is received. An explicit
 * silence token consumes a reply without delivery; non-reply directives do not.
 * All other mid-work
 * text is suppressed (reason 'narration'). The final answer is delivered
 * unconditionally outside this gate.
 */

import { isSilenceToken } from "@gajae-gateway/protocol";

export type InterimSuppressionReason =
	/** Nothing left after trimming. */
	| "empty"
	/** An explicit silent answer consumes one pending steer without delivery. */
	| "silent"
	/** Work narration without a preceding steer: not a response to a human injection. */
	| "narration";

export type InterimSpeechDecision =
	| { readonly deliver: true }
	| { readonly deliver: false; readonly reason: InterimSuppressionReason };

/**
 * Per-turn admission state for mid-work speech.
 *
 * Each verified echo reserves one conversational reply, including when
 * several steers arrive before the first reply.
 */
export class InterimSpeechGate {
	#pending = 0;

	notifySteered(): void {
		this.#pending++;
	}

	/** Return an admission when processing produced no local text delivery. */
	restoreAdmission(): void {
		this.#pending++;
	}

	/**
	 * Decides whether one streamed assistant message ships to the channel.
	 * Only call this for MID-WORK messages: the final answer is delivered by the
	 * caller unconditionally and must never pass through here.
	 */
	admit(text: string): InterimSpeechDecision {
		const trimmed = text.trim();
		if (!trimmed) return { deliver: false, reason: "empty" };
		if (this.#pending > 0) {
			this.#pending--;
			if (isSilenceToken(trimmed)) return { deliver: false, reason: "silent" };
			return { deliver: true };
		}
		return { deliver: false, reason: "narration" };
	}
}
