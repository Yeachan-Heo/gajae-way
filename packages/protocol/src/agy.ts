/** Minimum agy CLI version that supports `agy server`, `--server`, and `stream-json`. */
export const MIN_AGY_VERSION = "1.6.0";

/**
 * AGY identifies itself before reporting its version (`agy <version>`,
 * `agy version <version>`, `Antigravity CLI <version>`, etc.). Anchoring on a
 * line that starts with the product name rejects unrelated executables whose
 * `--version` output merely contains a high semver somewhere.
 */
const AGY_VERSION_LINE_RE =
	/^\s*(?:agy|antigravity)(?:[\s-]+cli)?(?:[\s:-]+version)?[\s:/=-]+v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)\s*$/i;

export function parseAgyVersion(output: string): string | undefined {
	for (const line of output.split(/\r?\n/)) {
		const match = AGY_VERSION_LINE_RE.exec(line);
		if (match?.[1] !== undefined) return match[1];
	}
	return undefined;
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
 * Shared runtime/setup check for `agy --version`: the process must exit 0 and
 * report a parseable version at least MIN_AGY_VERSION.
 */
export function checkAgyVersion(exitCode: number, stdout: string, stderr: string): AgyVersionCheck {
	const detected = parseAgyVersion(`${stdout}\n${stderr}`);
	if (exitCode !== 0 || !detected) return { ok: false, error: "invalid version response" };
	if (compareSemver(detected, MIN_AGY_VERSION) < 0) {
		return { ok: false, error: `requires agy >= ${MIN_AGY_VERSION}, found ${detected}` };
	}
	return { ok: true, version: detected };
}
