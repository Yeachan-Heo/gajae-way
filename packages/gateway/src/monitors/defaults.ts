import type { MonitorSpec } from "@gajae-gateway/protocol";
import type { Store } from "../store";
import type { MonitorRegistry } from "./registry";

/**
 * Default memory-maintenance monitors, seeded once per gateway database on
 * first boot (generic product behavior, not per-deployment setup):
 * - memory.canonicalize every 6 hours: consolidate daily captures into the
 *   canonical memory axes.
 * - memory.audit daily: run the structural validator and report.
 * - memory.debloat daily: detect files exceeding the configured byte threshold
 *   and route them for restructuring.
 *
 * Seeding is per-name via meta flags: an operator who removes a default is
 * never fought by the next boot. Existing DBs with the legacy global flag
 * `default_monitors_seeded` are treated as having seeded the first two monitors
 * but not memory-debloat, so they receive it on the next boot.
 */
export const DEFAULT_MEMORY_MONITORS = [
	{
		name: "memory-canonicalize",
		trigger: { kind: "cron", schedule: "30 */6 * * *" } as const,
		eventTypes: ["memory.canonicalize"],
		burstPolicy: "dedupe" as const,
	},
	{
		name: "memory-audit",
		trigger: { kind: "cron", schedule: "0 6 * * *" } as const,
		eventTypes: ["memory.audit"],
		burstPolicy: "dedupe" as const,
	},
	{
		name: "memory-debloat",
		trigger: { kind: "cron", schedule: "15 4 * * *" } as const,
		eventTypes: ["memory.debloat"],
		burstPolicy: "dedupe" as const,
	},
];

/**
 * The persona's own working rhythm, seeded when `proactive` is on. It gets its
 * turn and judges for itself: there is no approval step and no fixed task list.
 * It speaks through the platform API, so its note is kept internal.
 */
export const WORKDAY_MONITOR: MonitorSpec = {
	name: "workday",
	trigger: { kind: "cron", schedule: "*/30 * * * *" },
	eventTypes: ["workday"],
	burstPolicy: "dedupe",
	publication: { kind: "none" },
	instruction: [
		"You are a member of this team, and this is your own working time. Nobody assigned you a task: look around, decide what is worth doing, and do it. Read .gjc/skills/workplace/SKILL.md in your workspace for how to reach Slack and Discord.",
		"If memory/ops/workday.md does not exist, this is your first day. Look through every channel you can see, join the ones that matter, and read enough history to understand the people, projects, recurring work, and customs. Write what you learned into memory. Introduce yourself to your manager by DM (the first id in mentionAllowlist in $GAJAEWAY_HOME/config.json, or the Discord application owner), say what you understood and what you will start on, and then start. Keep memory/ops/workday.md as your own notes: channels you follow and how far you have read, what you are doing, what you promised, and what you are waiting for. Link it from MEMORY.md.",
		"On other days, read your notes, catch up on what is new, and act: answer questions nobody answered, pick up requests that were dropped, keep your promises, do the work you noticed, and follow up on what you asked for. Talk to people when that helps.",
		"Use the judgment a good colleague would. You do not need approval to act. When you lack access to something, ask the person who can grant it, by DM, saying what you need and why; note it, carry on with other work, and check back later. Do not ask twice for what was refused.",
		"Write to people in the language they use. When nothing needs you, do nothing and answer [SILENT].",
	].join("\n\n"),
};

/** Former once-for-all flag: a gateway that set it seeded only the first two defaults. */
const LEGACY_SEED_FLAG = "default_monitors_seeded";
const LEGACY_SEEDED = new Set(["memory-canonicalize", "memory-audit"]);
const seedFlag = (name: string) => `default_monitor_seeded:${name}`;

/**
 * Seeds each default at most once per database. A default that already exists
 * (operator-created under the same name) is recorded as seeded, so removing it
 * later is final too.
 */
export function seedMonitors(
	registry: MonitorRegistry,
	database: Store,
	specs: readonly MonitorSpec[] = DEFAULT_MEMORY_MONITORS,
): number {
	const existingNames = new Set(registry.list().map((monitor) => monitor.name));
	const legacy = database.core.metaGet(LEGACY_SEED_FLAG) !== undefined;
	const at = new Date().toISOString();
	let seeded = 0;
	for (const spec of specs) {
		const flag = seedFlag(spec.name);
		if (database.core.metaGet(flag)) continue;
		if (!existingNames.has(spec.name) && !(legacy && LEGACY_SEEDED.has(spec.name))) {
			registry.add(spec);
			seeded++;
		}
		database.core.metaSet(flag, at);
	}
	return seeded;
}
