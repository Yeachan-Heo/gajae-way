/** Minimum agy CLI version that supports `agy server`, `--server`, and `stream-json`. */
export const MIN_AGY_VERSION = "1.6.0";

const SEMVER =
	"v?(\\d+\\.\\d+\\.\\d+(?:-[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?(?:\\+[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?)";

/**
 * AGY may identify itself before reporting its version (`agy <version>`,
 * `agy version <version>`, `Antigravity CLI <version>`), but real releases
 * also print the bare version (`1.6.1`). The named form is stronger evidence;
 * the bare form is accepted only as a candidate that must then pass the
 * side-effect-free `--help` identity probe in `verifyAgyExecutable`.
 */
const AGY_NAMED_VERSION_LINE_RE = new RegExp(
	`^\\s*(?:agy|antigravity)(?:[\\s-]+cli)?(?:[\\s:-]+version)?[\\s:/=-]+${SEMVER}\\s*$`,
	"i",
);
const AGY_BARE_VERSION_LINE_RE = new RegExp(`^\\s*${SEMVER}\\s*$`, "i");

// `agy --help` (v1.5.19-v1.6.4) uses Go's flag package usage on stderr:
// `Usage of agy:` or `Usage of <path>/agy.exe:`. It also documents the
// stream-json print protocol flags and the `agy server` subcommand.
const AGY_HELP_USAGE_LINE_RE = /^\s*Usage of (?:.*[\\/])?agy(?:\.exe)?:\s*$/im;
const AGY_HELP_STREAM_JSON_RE = /\bstream-json\b/i;
const AGY_HELP_OUTPUT_FORMAT_RE = /--output-format\b/;

export interface ParsedAgyVersionResponse {
	readonly version: string;
	readonly identity: "named" | "bare";
}

export function parseAgyVersionResponse(output: string): ParsedAgyVersionResponse | undefined {
	let bare: string | undefined;
	for (const line of output.split(/\r?\n/)) {
		const named = AGY_NAMED_VERSION_LINE_RE.exec(line);
		if (named?.[1] !== undefined) return { version: named[1], identity: "named" };
		if (bare === undefined) {
			const match = AGY_BARE_VERSION_LINE_RE.exec(line);
			if (match?.[1] !== undefined) bare = match[1];
		}
	}
	return bare === undefined ? undefined : { version: bare, identity: "bare" };
}

export function parseAgyVersion(output: string): string | undefined {
	return parseAgyVersionResponse(output)?.version;
}

/** True only for the AGY CLI help response, never for unrelated tool usage text. */
export function parseAgyHelpIdentity(output: string): boolean {
	return (
		AGY_HELP_USAGE_LINE_RE.test(output) &&
		AGY_HELP_STREAM_JSON_RE.test(output) &&
		AGY_HELP_OUTPUT_FORMAT_RE.test(output)
	);
}

interface ParsedSemver {
	readonly major: number;
	readonly minor: number;
	readonly patch: number;
	readonly prerelease: readonly string[];
}

function parseSemver(version: string): ParsedSemver | undefined {
	const withoutBuild = version.split("+", 1)[0] ?? version;
	const hyphen = withoutBuild.indexOf("-");
	const core = hyphen >= 0 ? withoutBuild.slice(0, hyphen) : withoutBuild;
	const prereleaseText = hyphen >= 0 ? withoutBuild.slice(hyphen + 1) : "";
	const parts = core.split(".").map((part) => Number(part));
	if (parts.length !== 3 || parts.some((part) => !Number.isInteger(part) || part < 0)) return undefined;
	return {
		major: parts[0] as number,
		minor: parts[1] as number,
		patch: parts[2] as number,
		prerelease: prereleaseText ? prereleaseText.split(".") : [],
	};
}

export function compareSemver(left: string, right: string): number {
	const a = parseSemver(left);
	const b = parseSemver(right);
	if (!a || !b) return left.localeCompare(right);
	for (const key of ["major", "minor", "patch"] as const) {
		const diff = a[key] - b[key];
		if (diff !== 0) return diff;
	}
	if (a.prerelease.length === 0 && b.prerelease.length > 0) return 1;
	if (a.prerelease.length > 0 && b.prerelease.length === 0) return -1;
	const length = Math.max(a.prerelease.length, b.prerelease.length);
	for (let i = 0; i < length; i++) {
		const l = a.prerelease[i];
		const r = b.prerelease[i];
		if (l === undefined) return -1;
		if (r === undefined) return 1;
		if (l === r) continue;
		const lNumeric = /^\d+$/.test(l);
		const rNumeric = /^\d+$/.test(r);
		if (lNumeric && rNumeric) return Number(l) - Number(r);
		if (lNumeric) return -1;
		if (rNumeric) return 1;
		return l.localeCompare(r);
	}
	return 0;
}

export type AgyVersionCheck =
	| { readonly ok: true; readonly version: string }
	| { readonly ok: false; readonly error: string };

/**
 * Pure version check for an already-captured `agy --version` response. Both
 * the named and bare formats are accepted; identity for a bare response is
 * established separately by `verifyAgyExecutable`.
 */
export function checkAgyVersion(exitCode: number, stdout: string, stderr: string): AgyVersionCheck {
	const detected = parseAgyVersion(`${stdout}\n${stderr}`);
	if (exitCode !== 0 || !detected) return { ok: false, error: "invalid version response" };
	if (compareSemver(detected, MIN_AGY_VERSION) < 0) {
		return { ok: false, error: `requires agy >= ${MIN_AGY_VERSION}, found ${detected}` };
	}
	return { ok: true, version: detected };
}

export type AgyProbeOutcome =
	| { readonly state: "answered"; readonly exitCode: number; readonly stdout: string; readonly stderr: string }
	| { readonly state: "timeout" }
	| { readonly state: "error"; readonly detail: string };

export type AgyProbeRunner = (args: readonly string[], timeoutMs: number) => Promise<AgyProbeOutcome> | AgyProbeOutcome;

export type AgyVerificationResult =
	| { readonly ok: true; readonly version: string }
	| {
			readonly ok: false;
			readonly reason: "timeout" | "error" | "invalid-version" | "below-minimum" | "identity-unconfirmed";
			readonly probe: "--version" | "--help";
			readonly error: string;
			readonly version?: string;
	  };

/**
 * Shared setup/runtime verification for an `agy` executable. A named version
 * response identifies AGY directly; a bare version response must be confirmed
 * by a bounded, side-effect-free `agy --help` whose stream-json usage proves
 * the binary is AGY. The caller must have completed its trust guard before
 * invoking the runner.
 */
export async function verifyAgyExecutable(
	run: AgyProbeRunner,
	options: { readonly timeoutMs: number },
): Promise<AgyVerificationResult> {
	const timeoutMs = Math.max(1, Math.trunc(options.timeoutMs));
	const deadline = Date.now() + timeoutMs;
	const runProbe = async (args: readonly string[]): Promise<AgyProbeOutcome> => {
		const remaining = Math.max(1, deadline - Date.now());
		try {
			return await run(args, remaining);
		} catch (error) {
			return { state: "error", detail: error instanceof Error ? error.message : String(error) };
		}
	};
	const probeName = (args: readonly string[]): "--version" | "--help" =>
		args[0] === "--help" ? "--help" : "--version";

	const versionOutcome = await runProbe(["--version"]);
	if (versionOutcome.state === "timeout") {
		return {
			ok: false,
			reason: "timeout",
			probe: "--version",
			error: `agy --version timed out after ${timeoutMs}ms`,
		};
	}
	if (versionOutcome.state === "error") {
		return {
			ok: false,
			reason: "error",
			probe: "--version",
			error: `could not run agy --version (${versionOutcome.detail})`,
		};
	}
	const versionText = `${versionOutcome.stdout}\n${versionOutcome.stderr}`;
	const parsed = parseAgyVersionResponse(versionText);
	if (versionOutcome.exitCode !== 0 || !parsed) {
		return { ok: false, reason: "invalid-version", probe: "--version", error: "invalid version response" };
	}
	if (compareSemver(parsed.version, MIN_AGY_VERSION) < 0) {
		return {
			ok: false,
			reason: "below-minimum",
			probe: "--version",
			error: `requires agy >= ${MIN_AGY_VERSION}, found ${parsed.version}`,
			version: parsed.version,
		};
	}
	if (parsed.identity === "named") return { ok: true, version: parsed.version };

	const helpArgs = ["--help"] as const;
	const helpOutcome = await runProbe(helpArgs);
	if (helpOutcome.state === "timeout") {
		return {
			ok: false,
			reason: "timeout",
			probe: probeName(helpArgs),
			error: `agy --help timed out within ${timeoutMs}ms`,
		};
	}
	if (helpOutcome.state === "error") {
		return {
			ok: false,
			reason: "error",
			probe: probeName(helpArgs),
			error: `could not run agy --help (${helpOutcome.detail})`,
		};
	}
	const helpText = `${helpOutcome.stdout}\n${helpOutcome.stderr}`;
	if (helpOutcome.exitCode !== 0 || !parseAgyHelpIdentity(helpText)) {
		return {
			ok: false,
			reason: "identity-unconfirmed",
			probe: "--help",
			error: "invalid version response",
		};
	}
	return { ok: true, version: parsed.version };
}
