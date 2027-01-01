import type { CliEngine } from "@gajae-gateway/protocol";
import type { GjcModelSelection } from "../config";
import type { CliTurnDecoder } from "./cli-stream";

/** One turn launch, already resolved to values the CLI's flags take verbatim. */
export interface CliTurnLaunch {
	/** The CLI's native conversation to resume; absent on a session's first turn. */
	readonly conversationId?: string;
	readonly model?: string;
	readonly effort?: string;
	/** Absolute directories the turn may use besides its working directory. */
	readonly addDirs: readonly string[];
	/** Absolute paths of images staged for this turn. */
	readonly imagePaths: readonly string[];
}

/**
 * The per-engine half of `CliSessionPort`: how a turn is launched, how its
 * prompt is written, and how its stdout maps onto normalized stream events.
 * Session ownership, durability, fencing and delivery stay in the port.
 */
export interface CliTurnAdapter {
	readonly engine: CliEngine;
	/** "persistent" keeps one resident process per session; it must accept further prompts on stdin. */
	readonly transport: "per-turn" | "persistent";
	/** The CLI ends every finished turn with a result event, so an exit without one is a failure, not a reply. */
	readonly alwaysReportsResult?: true;
	buildArgs(launch: CliTurnLaunch): string[];
	encodePrompt(prompt: string): string;
	createDecoder(): CliTurnDecoder;
	resolveModel(selection: GjcModelSelection | undefined): { readonly model?: string; readonly effort?: string };
	/** Recognizes this engine's turn command line when a persisted operation carries no producer token. */
	isTurnCommand(command: string): boolean;
	/** Arguments that compact a conversation; absent when the CLI only compacts on its own. */
	compactArgs?(conversationId: string): string[];
	/**
	 * A successful compaction run cannot prove it reduced context (for example a
	 * CLI exit 0 that may be a no-op): the port reports `effectUnverified` and
	 * estimates the next turn's added tokens for the actor's post-turn check.
	 */
	readonly verifyCompactionEffect?: boolean;
	/** Capture a bounded, sanitized diagnostic detail from a failed compaction command's output. */
	readonly compactionFailureDetail?: boolean;
	/** True when the CLI refused the turn because it no longer holds the conversation it was asked to resume. */
	isMissingConversation?(error: string, conversationId: string): boolean;
	/**
	 * Provenance version recorded with each persisted native conversation ID. When
	 * a launch-policy change makes older transcripts unsafe to resume, bump this so
	 * a stored ID without the current version starts a clean conversation.
	 */
	readonly conversationPolicyVersion?: string;
}

/** The model id and thinking level of a validated selection; a preset was already resolved to a selector. */
export function selectorOf(selection: GjcModelSelection | undefined): string | undefined {
	const raw = typeof selection === "string" ? selection : selection?.preset;
	return raw?.trim() || undefined;
}
