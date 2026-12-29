import type { MonitorRecord } from "@gajae-gateway/protocol";
import type { MonitorRegistry } from "../monitors/registry";
import type { GjcModelSelection } from "../store/groups/bindings";
import { describeSelection, listModelChoiceOptions, type ModelChoice, parseModelArgument } from "./model-command";

/** What `/monitor` needs from the gateway; narrowed so the parser can be exercised without a server. */
export interface MonitorModelCommandContext {
	readonly registry: MonitorRegistry;
	readonly agentDir?: string;
	readonly includeProfile?: (name: string, definition: unknown) => boolean;
	readonly configModel?: GjcModelSelection;
	readonly providerModels?: readonly string[];
	/** Shared channels must not expose the owner's private model-choice inventory. */
	readonly sharedOrigin?: boolean;
	/**
	 * Persists the command's message-ID idempotency receipt. For monitor-mutating
	 * commands this runs inside the same store transaction as the registry update,
	 * so a crash cannot leave a model change without its replay guard.
	 */
	readonly persistReceipt?: (outcome: MonitorModelCommandOutcome) => void;
}

export interface MonitorModelCommandOutcome {
	readonly text: string;
	/** Present only when the registry was updated, so the caller can refresh monitor runtime state. */
	readonly changed?: MonitorRecord;
	/** True only when the monitor's effective model (override or gateway default) actually changed. */
	readonly effectiveModelChanged?: boolean;
	/** Present when an explicit override was cleared and no gateway default remains; bound sessions must be recreated. */
	readonly recreateSessions?: MonitorRecord;
}

export interface MonitorModelCommandReceipt {
	readonly text: string;
	readonly turnId: string;
	readonly deliveryId: string;
	readonly replyToMessageId?: string;
	readonly effect?: {
		readonly monitorId: string;
		readonly model: GjcModelSelection | null;
		readonly effectiveModelChanged: boolean;
		readonly recreatedSessions: boolean;
	};
}

export function monitorModelCommandReceiptKey(originKey: string, messageId: string): string {
	return `monitor_model_command_receipt:${JSON.stringify([originKey, messageId])}`;
}

export function parseMonitorModelCommandReceipt(raw: string | undefined): MonitorModelCommandReceipt | undefined {
	if (raw === undefined) return undefined;
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
		const record = value as Record<string, unknown>;
		if (
			typeof record.text !== "string" ||
			typeof record.turnId !== "string" ||
			!record.turnId ||
			typeof record.deliveryId !== "string" ||
			!record.deliveryId
		)
			return undefined;
		const replyToMessageId =
			typeof record.replyToMessageId === "string" && record.replyToMessageId ? record.replyToMessageId : undefined;
		return {
			text: record.text,
			turnId: record.turnId,
			deliveryId: record.deliveryId,
			...(replyToMessageId ? { replyToMessageId } : {}),
		};
	} catch {
		return undefined;
	}
}

function sameModelSelection(left: GjcModelSelection | undefined, right: GjcModelSelection | undefined): boolean {
	if (left === undefined || right === undefined) return left === right;
	if (typeof left === "string" || typeof right === "string") return left === right;
	return left.preset === right.preset;
}

function effectiveModel(monitor: MonitorRecord, context: MonitorModelCommandContext): GjcModelSelection | undefined {
	return (monitor.model as GjcModelSelection | undefined) ?? context.configModel;
}

const USAGE =
	"usage: `/monitor model <name|id> [<preset-or-selector>|default]` (escape ambiguous presets as `preset:<name>`)";
const DEFAULT_MODEL_LABEL = "default model";

/**
 * Advertise every choice with a label the parser maps back to the same selection:
 * bare `default` clears the override, `x/y` parses as a model selector, and
 * `model:`/`preset:` prefixes change the interpretation. Genuine model
 * selectors stay bare unless they need a `model:` escape to round-trip.
 */
function monitorChoiceLabel(choice: ModelChoice): string {
	const parsed = parseModelArgument(choice.value);
	if (choice.kind === "selector") {
		if (typeof parsed === "string" && parsed === choice.value) return choice.value;
		return `model:${choice.value}`;
	}
	if (choice.value === "default") return "preset:default";
	if (typeof parsed !== "string" && !("error" in parsed) && parsed.preset === choice.value) return choice.value;
	return `preset:${choice.value}`;
}

function notFound(target: string): MonitorModelCommandOutcome {
	return { text: `monitor not found: ${target}` };
}

function ambiguous(target: string, matches: readonly MonitorRecord[]): MonitorModelCommandOutcome {
	const candidates = matches.map((monitor) => `${monitor.name} (${monitor.monitorId})`).join(", ");
	return { text: `monitor "${target}" matches ${matches.length} monitors: ${candidates}. Use the monitor id.` };
}

async function describeMonitor(
	monitor: MonitorRecord,
	context: MonitorModelCommandContext,
): Promise<MonitorModelCommandOutcome> {
	const current = monitor.model ? describeSelection(monitor.model) : DEFAULT_MODEL_LABEL;
	if (context.sharedOrigin)
		return { text: `🦞 monitor **${monitor.name}** (${monitor.monitorId}) model: **${current}**.` };
	const choices = await listModelChoiceOptions(
		context.agentDir,
		context.configModel,
		context.providerModels ?? [],
		context.includeProfile ? { includeProfile: context.includeProfile } : {},
	);
	const choiceText = choices.length ? choices.map(monitorChoiceLabel).join(", ") : "(none)";
	return {
		text: `🦞 monitor **${monitor.name}** (${monitor.monitorId}) model: **${current}**. choices: ${choiceText}`,
	};
}

/**
 * Executes `/monitor model <name|id>` (show) and
 * `/monitor model <name|id> <preset-or-selector>|default` (update). Monitor
 * updates go through `MonitorRegistry.update`, the same path as the CLI/RPC
 * `monitor.update` verb, so validation and persistence stay identical.
 */
export async function applyMonitorModelCommand(
	text: string,
	context: MonitorModelCommandContext,
): Promise<MonitorModelCommandOutcome> {
	const finish = (outcome: MonitorModelCommandOutcome): MonitorModelCommandOutcome => {
		context.persistReceipt?.(outcome);
		return outcome;
	};
	const tokens = text
		.slice("/monitor".length)
		.trim()
		.split(/\s+/)
		.filter((token) => token !== "");
	if (tokens[0] !== "model") return finish({ text: USAGE });
	const body = tokens.slice(1);
	if (!body.length) return finish({ text: USAGE });

	const monitors = context.registry.list();
	const resolve = (target: string): MonitorRecord[] => {
		const byId = monitors.filter((monitor) => monitor.monitorId === target);
		if (byId.length) return byId;
		return monitors.filter((monitor) => monitor.name === target);
	};

	// A name may contain spaces, so a bare target is matched as the whole rest
	// before the last token is taken as a model selection.
	const wholeTarget = body.join(" ");
	const wholeMatches = resolve(wholeTarget);
	if (wholeMatches.length > 1) return finish(ambiguous(wholeTarget, wholeMatches));
	if (wholeMatches.length === 1) {
		// biome-ignore lint/style/noNonNullAssertion: length checked above
		return finish(await describeMonitor(wholeMatches[0]!, context));
	}
	if (body.length === 1) return finish(notFound(body[0] ?? ""));

	const selectionToken = body[body.length - 1] ?? "";
	const target = body.slice(0, -1).join(" ");
	const matches = resolve(target);
	if (matches.length === 0) return finish(notFound(target));
	if (matches.length > 1) return finish(ambiguous(target, matches));
	// biome-ignore lint/style/noNonNullAssertion: length checked above
	const monitor = matches[0]!;
	const before = monitor.model ? describeSelection(monitor.model) : DEFAULT_MODEL_LABEL;
	const beforeEffective = effectiveModel(monitor, context);

	if (selectionToken === "default") {
		// Clearing an explicit override while no gateway default exists can only
		// unset the model by replacing bound sessions. Persist that reset intent
		// and the command receipt in the same transaction as the override clear so
		// an interruption cannot strand sessions or replay the old mutation.
		const pendingSessionReset = beforeEffective !== undefined && context.configModel === undefined;
		let outcome: MonitorModelCommandOutcome | undefined;
		const updated = context.registry.update(
			{ monitorId: monitor.monitorId, model: undefined },
			{
				pendingSessionReset,
				beforeCommit: (updated) => {
					const afterEffective = effectiveModel(updated, context);
					const effectiveModelChanged = !sameModelSelection(beforeEffective, afterEffective);
					const recreateSessions = beforeEffective !== undefined && afterEffective === undefined ? updated : undefined;
					const next: MonitorModelCommandOutcome = {
						text: `🦞 monitor **${updated.name}**: ${before} → ${DEFAULT_MODEL_LABEL}`,
						changed: updated,
						...(effectiveModelChanged ? { effectiveModelChanged: true } : {}),
						...(recreateSessions ? { recreateSessions } : {}),
					};
					outcome = next;
					context.persistReceipt?.(next);
				},
			},
		);
		if (!updated) return finish(notFound(target));
		if (!outcome) throw new Error("monitor update committed without an outcome");
		return outcome;
	}

	const parsed = parseModelArgument(selectionToken);
	if (typeof parsed !== "string" && "error" in parsed)
		return finish({ text: `could not read that selection (${parsed.error}). ${USAGE}` });
	let receiptAttempted = false;
	try {
		let outcome: MonitorModelCommandOutcome | undefined;
		const updated = context.registry.update(
			{ monitorId: monitor.monitorId, model: parsed },
			{
				beforeCommit: (updated) => {
					receiptAttempted = true;
					const afterEffective = effectiveModel(updated, context);
					const effectiveModelChanged = !sameModelSelection(beforeEffective, afterEffective);
					const next: MonitorModelCommandOutcome = {
						text: `🦞 monitor **${updated.name}**: ${before} → ${describeSelection(parsed)}`,
						changed: updated,
						...(effectiveModelChanged ? { effectiveModelChanged: true } : {}),
					};
					outcome = next;
					context.persistReceipt?.(next);
				},
			},
		);
		if (!updated) return finish(notFound(target));
		if (!outcome) throw new Error("monitor update committed without an outcome");
		return outcome;
	} catch (error) {
		// A receipt persistence failure happened inside the update transaction and
		// rolled it back; surface it instead of retrying receipt storage outside.
		if (receiptAttempted) throw error;
		const reason = error instanceof Error ? error.message : String(error);
		return finish({ text: `could not update monitor ${monitor.name}: ${reason}` });
	}
}
