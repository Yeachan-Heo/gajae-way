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

import { isSilenceToken, isSilentOutput, parseFileReply, parseReactionReply } from "@gajae-gateway/protocol";

// The host echoes the user row but doesn't tag subsequent prose with a
// reply-to ID. Keep the procedural backstop even with a pending echo.
const workIntent =
	/^(?:(?:(?:now|next|first|then|starting by)[,:]?\s+)(?:let me |i(?:['’]ll| will| need to|['’]m going to) |going to |need to )?|(?:let me |i(?:['’]ll| will| need to|['’]m going to) |going to |need to ))(?:check|look|read|inspect|review|scan|search|query|grep|open|examine|dig|pull up|verify|edit|update|patch|run|test|write|apply|build|trace|follow|track|investigate|diagnose|reproduce|confirm|compare|measure|analyze|explore|locate|find|map|audit|validate)\b/i;
const workProgress =
	/^(?:(?:now|next|first|then)[,:]?\s+)?(?:i(?:['’]m| am) )?(?:still )?(?:checking|looking|reading|inspecting|reviewing|scanning|searching|querying|grepping|opening|examining|digging|pulling up|verifying|editing|updating|patching|running|testing|writing|applying|building|working|tracing|following|tracking|investigating|diagnosing|reproducing|confirming|comparing|measuring|analyzing|exploring|locating|finding|mapping|auditing|validating)\b(?!\s+(?:good|great|fine|ok|okay|solid|clean|promising|bad|rough|off|weird|sane)\b)/i;

function isWorkStep(text: string): boolean {
	const reactionReply = parseReactionReply(text);
	const withoutReaction = reactionReply?.body ?? text;
	const body = parseFileReply(withoutReaction)?.body ?? withoutReaction;
	// Reaction-only output is a directive reply (the caller restores its credit);
	// a file-only directive is held work output.
	if (!body.trim()) return reactionReply === undefined;
	return body.split(/[\n!?…]+|\.(?:\s+|$)|:\s+/).every((part) => {
		const sentence = part.trim();
		return (
			!sentence ||
			workIntent.test(sentence) ||
			workProgress.test(sentence) ||
			(/(보|볼|봐|본|확인|조회|검색|읽|살펴|점검|찾아|뒤져|훑어|파악)/.test(sentence) &&
				/(게요|게용|겠습니다|겠어요|겠네요|려고요|려구요|볼까|중이|중입니다|고 있|부터요)/.test(sentence))
		);
	});
}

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
	admit(text: string, content?: unknown): InterimSpeechDecision {
		const trimmed = text.trim();
		if (!trimmed) return { deliver: false, reason: "empty" };
		if (this.#pending > 0) {
			const toolStep = Array.isArray(content) && content.some((part) => part?.type === "toolCall");
			if (toolStep || (!isSilentOutput(trimmed) && isWorkStep(trimmed))) return { deliver: false, reason: "narration" };
			this.#pending--;
			if (isSilenceToken(trimmed)) return { deliver: false, reason: "silent" };
			return { deliver: true };
		}
		return { deliver: false, reason: "narration" };
	}
}
