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
 * the next assistant message after each steer is received. All other mid-work
 * text is suppressed (reason 'narration'). The final answer is delivered
 * unconditionally outside this gate.
 */

/**
 * Configuration for interim speech delivery.
 * Since delivery is now steer-driven, limits are not applicable and this
 * type is kept empty for future extensibility.
 */
export type InterimSpeechLimits = Record<string, never>;

export type InterimSuppressionReason =
	/** Nothing left after trimming. */
	| "empty"
	/** Work narration without a preceding steer: not a response to a human injection. */
	| "narration";

export type InterimSpeechDecision =
	| { readonly deliver: true }
	| { readonly deliver: false; readonly reason: InterimSuppressionReason };

/**
 * Per-turn admission state for mid-work speech.
 *
 * Delivery is steer-driven: notifySteered() is called by the gateway when
 * frame.steerEcho is true, and the next call to admit() will deliver the
 * assistant text. All subsequent admit() calls suppress with reason 'narration'
 * until the next steer.
 */
export class InterimSpeechGate {
	#shouldDeliverNext = false;

	constructor(_limits?: Partial<InterimSpeechLimits>) {
		// Limits parameter kept for API compatibility; not used in steer-driven mode.
	}

	/**
	 * Signal that a steer was received. The next call to admit() will deliver,
	 * and all subsequent admit() calls suppress with reason 'narration' until
	 * the next notifySteered() call.
	 */
	notifySteered(): void {
		this.#shouldDeliverNext = true;
	}

	/**
	 * Decides whether one streamed assistant message ships to the channel.
	 * Only call this for MID-WORK messages: the final answer is delivered by the
	 * caller unconditionally and must never pass through here.
	 */
	admit(text: string, _nowMs: number): InterimSpeechDecision {
		const trimmed = text.trim();
		if (!trimmed) return { deliver: false, reason: "empty" };
		if (this.#shouldDeliverNext) {
			this.#shouldDeliverNext = false;
			return { deliver: true };
		}
		return { deliver: false, reason: "narration" };
	}
}
