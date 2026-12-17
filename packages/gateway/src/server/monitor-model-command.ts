import type { MonitorRecord } from "@gajae-gateway/protocol";
import type { MonitorRegistry } from "../monitors/registry";
import type { GjcModelSelection } from "../store/groups/bindings";
import { describeSelection, listModelChoices, parseModelArgument } from "./model-command";

/** What `/monitor` needs from the gateway; narrowed so the parser can be exercised without a server. */
export interface MonitorModelCommandContext {
	readonly registry: MonitorRegistry;
	readonly agentDir?: string;
	readonly configModel?: GjcModelSelection;
	readonly providerModels?: readonly string[];
}

export interface MonitorModelCommandOutcome {
	readonly text: string;
	/** Present only when the registry was updated, so the caller can refresh monitor runtime state. */
	readonly changed?: MonitorRecord;
}

const USAGE = "usage: `/monitor model <name|id> [<preset-or-selector>|default]`";
const DEFAULT_MODEL_LABEL = "default model";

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
	const choices = await listModelChoices(context.agentDir, context.configModel, context.providerModels ?? []);
	const current = monitor.model ? describeSelection(monitor.model) : DEFAULT_MODEL_LABEL;
	const choiceText = choices.length ? choices.join(", ") : "(none)";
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
	const tokens = text
		.slice("/monitor".length)
		.trim()
		.split(/\s+/)
		.filter((token) => token !== "");
	if (tokens[0] !== "model") return { text: USAGE };
	const body = tokens.slice(1);
	if (!body.length) return { text: USAGE };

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
	if (wholeMatches.length > 1) return ambiguous(wholeTarget, wholeMatches);
	if (wholeMatches.length === 1) {
		// biome-ignore lint/style/noNonNullAssertion: length checked above
		return await describeMonitor(wholeMatches[0]!, context);
	}
	if (body.length === 1) return notFound(body[0] ?? "");

	const selectionToken = body[body.length - 1] ?? "";
	const target = body.slice(0, -1).join(" ");
	const matches = resolve(target);
	if (matches.length === 0) return notFound(target);
	if (matches.length > 1) return ambiguous(target, matches);
	// biome-ignore lint/style/noNonNullAssertion: length checked above
	const monitor = matches[0]!;
	const before = monitor.model ? describeSelection(monitor.model) : DEFAULT_MODEL_LABEL;

	if (selectionToken === "default") {
		const updated = context.registry.update({ monitorId: monitor.monitorId, model: undefined });
		if (!updated) return notFound(target);
		return { text: `🦞 monitor **${updated.name}**: ${before} → ${DEFAULT_MODEL_LABEL}`, changed: updated };
	}

	const parsed = parseModelArgument(selectionToken);
	if (typeof parsed !== "string" && "error" in parsed)
		return { text: `could not read that selection (${parsed.error}). ${USAGE}` };
	try {
		const updated = context.registry.update({ monitorId: monitor.monitorId, model: parsed });
		if (!updated) return notFound(target);
		return { text: `🦞 monitor **${updated.name}**: ${before} → ${describeSelection(parsed)}`, changed: updated };
	} catch (error) {
		const reason = error instanceof Error ? error.message : String(error);
		return { text: `could not update monitor ${monitor.name}: ${reason}` };
	}
}
