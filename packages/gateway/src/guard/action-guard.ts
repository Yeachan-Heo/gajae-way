import { homedir } from "node:os";
import { basename, resolve, sep } from "node:path";

export type ActionGuardMode = "permissive" | "restricted";
export type ActionGuardResult =
	| { readonly allowed: true }
	| {
			readonly refused: true;
			readonly floor: "unrecoverable" | "path-scope" | "gjc-direct-spawn";
			readonly reason: string;
	  };

/**
 * The monitor script launcher checks resolved argv before spawning in either
 * guard mode. Persona turns receive ACTION_GUARD_SYSTEM_NOTICE as guidance;
 * their tool commands do not pass through this checker.
 */
export class ActionGuard {
	readonly #home: string;
	readonly #gajaewayHome: string;
	readonly mode: ActionGuardMode;

	constructor(
		options: { readonly mode?: ActionGuardMode; readonly home?: string; readonly gajaewayHome?: string } = {},
	) {
		this.mode = options.mode ?? "permissive";
		this.#home = resolve(options.home ?? homedir());
		this.#gajaewayHome = resolve(options.gajaewayHome ?? process.env.GAJAEWAY_HOME ?? `${this.#home}/.gajaeway`);
	}

	checkCommand(input: string | readonly string[]): ActionGuardResult {
		const command = typeof input === "string" ? input : input.join(" ");
		if (isUnrecoverable(command))
			return { refused: true, floor: "unrecoverable", reason: "unrecoverable command floor" };
		if (violatesPathScope(command, this.#home, this.#gajaewayHome))
			return { refused: true, floor: "path-scope", reason: "recursive deletion path is outside permitted scope" };
		if (typeof input === "string" ? spawnsGjcDirectly(input) : launchesGjc(input))
			return {
				refused: true,
				floor: "gjc-direct-spawn",
				reason: "gjc sessions must be launched through gajaeway work.start",
			};
		return { allowed: true };
	}
}

export const ACTION_GUARD_SYSTEM_NOTICE =
	"Never execute unrecoverable commands or recursively delete $HOME itself or absolute paths outside $HOME and $GAJAEWAY_HOME. These safety floors are unoverridable. Never launch gjc sessions directly from a turn (tmux/nohup/setsid gjc, gjc -p, gjc sdk session create): delegated long coding work uses gateway work.start (optionally with a model preset), work.status for read-only observation, and work.steer for an open attempt; an accepted start receipt is not completion. A caller timeout or disconnect does not cancel admission or settle the worker; unknown work lane, a missing attempt or an older attempt does not prove a lost request will not be admitted. Observe and reconcile the original request; never blindly retry, even with the same name, which is not an idempotency key. Use work.retire only after the attempt settles and ownership is proven. When the owner adds a standing prohibition or constraint mid-conversation, register it with `gajaeway work directive add <text>`: it is steered into this conversation's running lanes and prepended to every later lane start. Synchronous work.run is response-only. Only gateway-owned lanes are counted against the lane cap, indexed, and retired. Delegated lanes report to you, not to chat: a work.start lane is bound to this conversation, and its settled result arrives here as an internal lane report turn (not from a human). Lane -> you -> human is the formal path; relay what the conversation needs in your own words, or answer [SILENT].";

function isUnrecoverable(command: string): boolean {
	return (
		/(?:^|[;&|]\s*|\s)rm\s+(?:-[A-Za-z]*[rRfF][A-Za-z]*\s+|--recursive\s+)(?:--no-preserve-root\s+)?\/(?:\s|$)/.test(
			command,
		) ||
		/\brm\s+--no-preserve-root\b/.test(command) ||
		/\bmkfs(?:\.[\w-]+)?\s+(?:\S+\s+)*\/dev\/(?:sd|vd|xvd|nvme|disk)\S*/.test(command) ||
		/\bdd\b[^\n]*\bof=\/dev\//.test(command) ||
		/:\(\)\s*\{\s*:\|:\s*&\s*}\s*;\s*:/s.test(command)
	);
}

function violatesPathScope(command: string, home: string, gajaewayHome: string): boolean {
	const match =
		/(?:^|[;&|]\s*)rm\s+(?:-[A-Za-z]*[rR][A-Za-z]*\s+|--recursive\s+)(?:--[^\s]+\s+)*(~\/[^\s;|&]*|~|\/[^\s;|&]*)/g;
	for (const found of command.matchAll(match)) {
		const raw = found[1];
		if (!raw) continue;
		if (!raw.startsWith("/") && raw !== "~" && !raw.startsWith("~/")) continue;
		const target = raw === "~" ? home : raw.startsWith("~/") ? resolve(home, raw.slice(2)) : resolve(raw);
		if (target === home || (!within(target, home) && !within(target, gajaewayHome))) return true;
	}
	return false;
}

function within(path: string, parent: string): boolean {
	return path === parent || path.startsWith(`${parent}${sep}`);
}

// Recognize simple shell lists, keeping quoted arguments (including work payloads)
// intact. This is not a shell interpreter: no expansions, substitutions or eval.
function spawnsGjcDirectly(command: string): boolean {
	const argv: string[] = [];
	for (const [token] of command.matchAll(/'[^']*'|"(?:\\.|[^"\\])*"|[;&|\n]|[^\s;&|'"]+/g)) {
		if (/^[;&|\n]$/.test(token)) {
			if (launchesGjc(argv)) return true;
			argv.length = 0;
		} else {
			argv.push(token.startsWith("'") || token.startsWith('"') ? token.slice(1, -1) : token);
		}
	}
	return launchesGjc(argv);
}

const nonSpawning = new Set(["state", "version", "help", "accounts", "setup", "skill", "move"]);
const nonSpawningFlags = new Set(["-v", "--version", "-h", "--help"]);

function launchesGjc(argv: readonly string[]): boolean {
	let i = 0;
	while (/^[A-Za-z_]\w*=/.test(argv[i] ?? "")) i++;
	if (argv[i] === "exec") i++;
	const executable = basename(argv[i++] ?? "");
	if (executable === "gjc") return spawnsSession(argv, i);

	// Only inspect the wrapped command, not arbitrary arguments or later commands.
	if (executable === "tmux") {
		if (!["new-session", "new-window", "send-keys"].includes(argv[i++] ?? "")) return false;
	} else if (executable !== "screen" && executable !== "nohup" && executable !== "setsid") return false;

	while (argv[i]?.startsWith("-")) {
		const option = argv[i++] ?? "";
		if (option === "--") break;
		if (executable === "tmux" && /^-[centsxy]$/.test(option)) i++;
		if (executable === "screen" && /^-[cSt]$/.test(option)) i++;
	}
	const target = argv[i] ?? "";
	// tmux also accepts a whole shell command in one argument.
	if (executable === "tmux" && /\s/.test(target)) return spawnsGjcDirectly(target);
	return basename(target) === "gjc" && spawnsSession(argv, i + 1);
}

function spawnsSession(argv: readonly string[], i: number): boolean {
	const arg = argv[i];
	if (arg === "sdk") return argv[i + 1] === "session" && argv[i + 2] === "create";
	// Only explicitly verified non-spawning flags are safe; unknown flags such as
	// --tmux (with or without a prompt) can launch a standalone session.
	if (arg?.startsWith("-")) return !nonSpawningFlags.has(arg);
	return !arg || !nonSpawning.has(arg);
}
