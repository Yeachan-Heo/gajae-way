import { createHash } from "node:crypto";

/** Admin turn views classify a failed diagnostic by this prefix; keep it one predicate. */
export function isTurnFailureNotice(text: string): boolean {
	return text.trimStart().startsWith("[turn failed]");
}

/**
 * Identity of the turn's ONE terminal reply slot per part: the inbound trigger
 * and the part index, never the text. A regenerated or reconciled second answer
 * for the same trigger hashes to the same row and is dropped by the ledger.
 */
export function deterministicTerminalDeliveryId(originKey: string, triggerMessageId: string, part: number): string {
	return `gw-t-${createHash("sha256").update(`${originKey}|${triggerMessageId}|${part}`).digest("hex").slice(0, 32)}`;
}

/**
 * Identity of the local preflight model-not-selected refusal notice: the same
 * trigger redelivered reuses its one ledger row instead of emitting a burst.
 */
export function deterministicModelRefusalDeliveryId(originKey: string, triggerMessageId: string): string {
	return `gw-m-${createHash("sha256")
		.update(JSON.stringify([originKey, triggerMessageId, "model_not_selected"]))
		.digest("hex")
		.slice(0, 32)}`;
}
