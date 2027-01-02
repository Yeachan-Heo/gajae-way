import type { CliEngine } from "@gajae-gateway/protocol";
import type { GjcModelSelection } from "../config";
import type { CliStreamEvent, CliTurnDecoder, CliUsage } from "./cli-stream";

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
	/**
	 * How long a per-turn process may stay silent after a result before the port
	 * ends it. Longer for a CLI that keeps running background work and reports again.
	 */
	readonly resultGraceMs?: number;
	/** Reads the conversation's context size after a turn, for a CLI whose stream does not report it. */
	readContextUsage?(conversationId: string): Promise<CliUsage | undefined>;
	buildArgs(launch: CliTurnLaunch): string[];
	encodePrompt(prompt: string): string;
	createDecoder(): CliTurnDecoder;
	resolveModel(selection: GjcModelSelection | undefined): { readonly model?: string; readonly effort?: string };
	/** Recognizes this engine's turn command line when a persisted operation carries no producer token. */
	isTurnCommand(command: string): boolean;
	/** How to have a conversation compacted; absent when the CLI only compacts on its own. */
	readonly compaction?: {
		/** Sent as an ordinary prompt of the conversation. */
		readonly prompt: string;
		/** True for the output that proves the conversation was compacted. */
		isDone(event: CliStreamEvent): boolean;
	};
	/** True when the CLI reports an error it raises before it sends a prompt to a model. */
	isUnsubmitted?(error: string): boolean;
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
