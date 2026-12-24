import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry } from "../src/monitors/registry";
import {
	normalizeRepositoryIdentity,
	repositoryIdentitiesMatch,
	repositoryPathMatchesIdentity,
} from "../src/repository-identity";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";

function updateWithCanonical(registry: MonitorRegistry, monitorId: string, canonicalRepository: string | null) {
	return registry.update({ monitorId, canonicalRepository } as never);
}

test("schema 67 databases migrate cleanly to nullable monitor canonical repository identity", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const registry = new MonitorRegistry(initial);
		const created = registry.add({
			name: "repo-followup-clawhip",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["repo-followup.clawhip.hourly"],
		});
		initial.close();

		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitors DROP COLUMN canonical_repository;
				DELETE FROM schema_migrations WHERE version >= 68;
			`);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 67 });
			expect(
				legacy
					.query("PRAGMA table_info(monitors)")
					.all()
					.some((column) => (column as { name: string }).name === "canonical_repository"),
			).toBe(false);
		} finally {
			legacy.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(70);
			expect(upgraded.monitors.row(created.monitorId)?.canonical_repository).toBeNull();
			const upgradedRegistry = new MonitorRegistry(upgraded);
			expect(upgradedRegistry.get(created.monitorId)?.canonicalRepository).toBeUndefined();
		} finally {
			upgraded.close();
		}

		const reopened = await Store.open(path);
		try {
			const reopenedRegistry = new MonitorRegistry(reopened);
			expect(() =>
				updateWithCanonical(reopenedRegistry, created.monitorId, "https://github.com/Acme/Clawhip.git"),
			).toThrow("immutable");
			expect(reopened.monitors.row(created.monitorId)?.canonical_repository).toBeNull();
			const bound = reopenedRegistry.add(
				{
					name: "repo-followup-clawhip",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.clawhip.hourly"],
					canonicalRepository: "https://github.com/Acme/Clawhip.git",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(bound.canonicalRepository).toBe(":remote:github.com/acme/clawhip");
			expect(reopened.monitors.row(bound.monitorId)?.canonical_repository).toBe(":remote:github.com/acme/clawhip");
			expect(() => updateWithCanonical(reopenedRegistry, bound.monitorId, "clawhip")).toThrow("canonicalRepository");
			expect(() => updateWithCanonical(reopenedRegistry, bound.monitorId, null)).toThrow("create a new monitor ID");
			expect(reopened.monitors.row(bound.monitorId)?.canonical_repository).toBe(":remote:github.com/acme/clawhip");
		} finally {
			reopened.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("repository identity keeps remote folding while separating local paths and file URLs", () => {
	expect(normalizeRepositoryIdentity("https://github.com/Acme/Clawhip.git")).toBe(":remote:github.com/acme/clawhip");
	expect(normalizeRepositoryIdentity("git@github.com:Acme/Clawhip.git")).toBe(":remote:github.com/acme/clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/Acme/Clawhip")).toBe(":local:srv/repositories/Acme/Clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/acme/clawhip")).toBe(":local:srv/repositories/acme/clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/Acme/Clawhip")).not.toBe(
		normalizeRepositoryIdentity("/srv/repositories/acme/clawhip"),
	);
	const fileUpper = normalizeRepositoryIdentity("file:///srv/Acme/repo.git");
	const fileLower = normalizeRepositoryIdentity("file:///srv/acme/repo.git");
	expect(fileUpper).toBe(":local:srv/Acme/repo.git");
	expect(fileLower).toBe(":local:srv/acme/repo.git");
	expect(fileUpper).not.toBe(fileLower);
	expect(normalizeRepositoryIdentity(fileUpper!)).toBe(fileUpper);
	expect(fileUpper).toBe(normalizeRepositoryIdentity("/srv/Acme/repo.git"));
	// Local filesystem identities preserve the literal final component, so a
	// checkout named `repo.git` and one named `repo` never alias.
	const plainLocal = normalizeRepositoryIdentity("/srv/repos/Acme/Clawhip");
	const gitSuffixedLocal = normalizeRepositoryIdentity("/srv/repos/Acme/Clawhip.git");
	expect(plainLocal).toBe(":local:srv/repos/Acme/Clawhip");
	expect(gitSuffixedLocal).toBe(":local:srv/repos/Acme/Clawhip.git");
	expect(plainLocal).not.toBe(gitSuffixedLocal);
	expect(repositoryIdentitiesMatch("/srv/repos/Acme/Clawhip", "/srv/repos/Acme/Clawhip.git")).toBe(false);
	const remoteWithLocalShape = normalizeRepositoryIdentity("https://host/srv/repo.git");
	expect(remoteWithLocalShape).toBe(":remote:host/srv/repo");
	expect(remoteWithLocalShape).not.toBe(normalizeRepositoryIdentity("/srv/repo"));
	// A remote path name that looks like the local kind prefix cannot alias a local path.
	expect(normalizeRepositoryIdentity("https://host/local:/srv/repo.git")).not.toBe(
		normalizeRepositoryIdentity("/srv/repo"),
	);
});

test("repository identity includes forge hosts, expands home and decodes file URLs", () => {
	expect(normalizeRepositoryIdentity("https://forge-b.example/acme/repo")).toBe(":remote:forge-b.example/acme/repo");
	expect(normalizeRepositoryIdentity("https://forge-b.example/acme/repo")).not.toBe(
		normalizeRepositoryIdentity("https://github.com/acme/repo"),
	);
	expect(repositoryIdentitiesMatch("https://forge-b.example/acme/repo", "https://github.com/acme/repo")).toBe(false);
	// Unknown hosts preserve remote path case; only documented case-insensitive
	// providers fold owner/repo paths.
	expect(normalizeRepositoryIdentity("https://forge.example/Acme/Repo.git")).toBe(":remote:forge.example/Acme/Repo");
	expect(normalizeRepositoryIdentity("https://forge.example/acme/repo.git")).toBe(":remote:forge.example/acme/repo");
	expect(normalizeRepositoryIdentity("git@forge.example:Acme/Repo.git")).toBe(":remote:forge.example/Acme/Repo");
	expect(repositoryIdentitiesMatch("https://forge.example/Acme/Repo.git", "https://forge.example/acme/repo.git")).toBe(
		false,
	);
	expect(normalizeRepositoryIdentity("https://github.com/Acme/Repo.git")).toBe(":remote:github.com/acme/repo");
	// Bare owner/repo tokens remain host-agnostic.
	expect(repositoryIdentitiesMatch("acme/repo", "https://github.com/acme/repo")).toBe(true);
	expect(repositoryIdentitiesMatch("https://github.com/acme/repo", "https://github.com/acme/repo")).toBe(true);

	const tilde = normalizeRepositoryIdentity("~/Acme/repo");
	expect(tilde).toBe(
		`:local:${homedir()
			.split(/[\\/]+/)
			.filter(Boolean)
			.join("/")}/Acme/repo`,
	);
	expect(tilde).toBe(normalizeRepositoryIdentity(join(homedir(), "Acme", "repo")));
	expect(repositoryPathMatchesIdentity(join(homedir(), "Acme", "repo"), tilde!)).toBe(true);

	const encodedFile = normalizeRepositoryIdentity("file:///srv/Acme%20Group/repo.git");
	expect(encodedFile).toBe(normalizeRepositoryIdentity("/srv/Acme Group/repo.git"));
	expect(encodedFile).toBe(":local:srv/Acme Group/repo.git");
	expect(repositoryPathMatchesIdentity("/srv/Acme Group/repo.git", encodedFile!)).toBe(true);
});

test("local repository identity paths compare in full while remote tokens never suffix-match local paths", () => {
	const identity = normalizeRepositoryIdentity("/srv/repos/acme/repo")!;
	expect(identity).toBe(":local:srv/repos/acme/repo");
	expect(repositoryPathMatchesIdentity("/srv/repos/acme/repo", identity)).toBe(true);
	expect(repositoryPathMatchesIdentity("/tmp/srv/repos/acme/repo", identity)).toBe(false);
	// A hosted scope carries a forge host that a local cwd path cannot prove.
	const hostedRemote = normalizeRepositoryIdentity("https://github.com/acme/repo")!;
	expect(repositoryPathMatchesIdentity("/tmp/srv/repos/acme/repo", hostedRemote)).toBe(false);
	expect(
		repositoryPathMatchesIdentity("/srv/acme/clawhip", normalizeRepositoryIdentity("https://github.com/acme/clawhip")!),
	).toBe(false);
	const hostlessRemote = normalizeRepositoryIdentity("acme/repo")!;
	expect(repositoryPathMatchesIdentity("/tmp/srv/repos/acme/repo", hostlessRemote)).toBe(false);
	expect(repositoryPathMatchesIdentity("/srv/acme/repo", hostlessRemote)).toBe(false);
});

test.skipIf(process.platform === "win32")("local repository identities resolve dot segments lexically", () => {
	expect(normalizeRepositoryIdentity("/srv/repos/Acme/extra/../Clawhip")).toBe(":local:srv/repos/Acme/Clawhip");
	expect(normalizeRepositoryIdentity("/srv/repos/Acme/./Clawhip")).toBe(":local:srv/repos/Acme/Clawhip");
	expect(normalizeRepositoryIdentity("/srv/repos/Acme/extra/../Clawhip")).toBe(
		normalizeRepositoryIdentity("/srv/repos/Acme/Clawhip"),
	);
	expect(repositoryIdentitiesMatch("/srv/repos/Acme/extra/../Clawhip", "/srv/repos/Acme/Clawhip")).toBe(true);
	expect(
		repositoryPathMatchesIdentity(
			"/srv/repos/Acme/extra/../Clawhip",
			normalizeRepositoryIdentity("/srv/repos/Acme/Clawhip")!,
		),
	).toBe(true);
	expect(normalizeRepositoryIdentity("/srv/../Clawhip")).toBe(":local:Clawhip");
	expect(normalizeRepositoryIdentity("/../Clawhip")).toBeUndefined();
	expect(normalizeRepositoryIdentity("/srv/../..")).toBeUndefined();
	expect(normalizeRepositoryIdentity("/srv/../../Clawhip")).toBeUndefined();
	expect(normalizeRepositoryIdentity("/srv/repos/Acme/Clawhip/..")).toBe(":local:srv/repos/Acme");
});

test("Windows local repository identities preserve drive, UNC and drive-rooted kinds", () => {
	const unc = normalizeRepositoryIdentity("\\\\server\\share\\repo", "win32");
	const driveRootedBackslash = normalizeRepositoryIdentity("\\server\\share\\repo", "win32");
	const driveRootedSlash = normalizeRepositoryIdentity("/server/share/repo", "win32");
	const drive = normalizeRepositoryIdentity("C:\\server\\share\\repo", "win32");
	expect(unc).toBe(":local://server/share/repo");
	expect(driveRootedBackslash).toBe(":local:/server/share/repo");
	expect(driveRootedSlash).toBe(":local:/server/share/repo");
	expect(drive).toBe(":local:C:/server/share/repo");
	expect(new Set([unc, driveRootedBackslash, drive]).size).toBe(3);
	expect(normalizeRepositoryIdentity(unc!, "win32")).toBe(unc);
	expect(normalizeRepositoryIdentity(driveRootedBackslash!, "win32")).toBe(driveRootedBackslash);
	expect(repositoryIdentitiesMatch("\\\\server\\share\\repo", "\\server\\share\\repo", "win32")).toBe(false);
	expect(repositoryIdentitiesMatch("\\\\server\\share\\repo", "\\\\server\\share\\repo", "win32")).toBe(true);
	expect(repositoryIdentitiesMatch("\\server\\share\\repo", "/server/share/repo", "win32")).toBe(true);
	expect(repositoryPathMatchesIdentity("\\\\server\\share\\repo", unc!, "win32")).toBe(true);
	expect(repositoryPathMatchesIdentity("\\server\\share\\repo", unc!, "win32")).toBe(false);
	expect(repositoryPathMatchesIdentity("\\\\server\\share\\repo", driveRootedBackslash!, "win32")).toBe(false);
	// Dot segments cannot escape a Windows root: UNC share depth is 2, drive depth is 1.
	expect(normalizeRepositoryIdentity("\\\\server\\share\\sub\\..\\repo", "win32")).toBe(unc);
	expect(normalizeRepositoryIdentity("\\\\server\\share\\..\\repo", "win32")).toBeUndefined();
	expect(normalizeRepositoryIdentity("\\..\\repo", "win32")).toBeUndefined();
	expect(normalizeRepositoryIdentity("C:\\..\\repo", "win32")).toBeUndefined();
});

test("raw SCP Remote: input stays distinct from internal typed identities", () => {
	const rawScp = normalizeRepositoryIdentity("Remote:/acme/repo")!;
	expect(rawScp).toBe(":remote:remote/acme/repo");
	expect(normalizeRepositoryIdentity(rawScp)).toBe(rawScp);
	expect(repositoryIdentitiesMatch("Remote:/acme/repo", "https://github.com/acme/repo.git")).toBe(false);
	expect(normalizeRepositoryIdentity("Local:/srv/repo")).toBe(":remote:local/srv/repo");
	const github = normalizeRepositoryIdentity("https://github.com/acme/repo.git")!;
	expect(normalizeRepositoryIdentity(github)).toBe(github);
	expect(repositoryIdentitiesMatch(github, "https://github.com/Acme/Repo.git")).toBe(true);
});

test.skipIf(process.platform === "win32")(
	"POSIX local repository paths keep literal backslashes and allow one-segment absolute roots",
	() => {
		const backslash = normalizeRepositoryIdentity("/srv/acme\\repo");
		const slash = normalizeRepositoryIdentity("/srv/acme/repo");
		expect(backslash).toBe(":local:srv/acme\\repo");
		expect(slash).toBe(":local:srv/acme/repo");
		expect(backslash).not.toBe(slash);
		expect(repositoryIdentitiesMatch("/srv/acme\\repo", "/srv/acme/repo")).toBe(false);
		expect(repositoryPathMatchesIdentity("/srv/acme\\repo", slash!)).toBe(false);
		expect(repositoryPathMatchesIdentity("/srv/acme/repo", backslash!)).toBe(false);
		expect(repositoryPathMatchesIdentity("/srv/acme\\repo", backslash!)).toBe(true);
		expect(normalizeRepositoryIdentity("file:///srv/acme%5Crepo")).toBe(backslash);
		expect(normalizeRepositoryIdentity("file:///srv/acme/repo")).toBe(slash);
		expect(normalizeRepositoryIdentity("~/acme\\repo")).not.toBe(normalizeRepositoryIdentity("~/acme/repo"));

		const rootRepo = normalizeRepositoryIdentity("/repo");
		expect(rootRepo).toBe(":local:repo");
		expect(normalizeRepositoryIdentity(rootRepo!)).toBe(rootRepo);
		expect(repositoryIdentitiesMatch("/repo", "/repo")).toBe(true);
		expect(repositoryPathMatchesIdentity("/repo", rootRepo!)).toBe(true);
		expect(repositoryPathMatchesIdentity("/other/repo", rootRepo!)).toBe(false);
		// Remote and bare-token identities still require owner/repository segments.
		expect(normalizeRepositoryIdentity("acme")).toBeUndefined();
		expect(normalizeRepositoryIdentity("https://github.com/repo")).toBeUndefined();
		expect(normalizeRepositoryIdentity("git@github.com:repo")).toBeUndefined();
	},
);

test("monitor canonicalRepository rejects a contradictory event token", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-tokens-"));
	const path = join(directory, "gateway.db");
	try {
		const store = await Store.open(path);
		try {
			const registry = new MonitorRegistry(store);
			expect(() =>
				registry.add(
					{
						name: "repo-followup-clawhip",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["repo-followup.clawhip.hourly", "repo-followup.other.hourly"],
						canonicalRepository: "https://github.com/acme/clawhip.git",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("agree");
			expect(() =>
				registry.add(
					{
						name: "repo-followup-clawhip",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["repo-followup.other.hourly"],
						canonicalRepository: "https://github.com/acme/clawhip.git",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("agree");
			const created = registry.add(
				{
					name: "repo-followup-repo",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.repo.hourly"],
					canonicalRepository: "https://github.com/acme/repo.git",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(() =>
				registry.update({
					monitorId: created.monitorId,
					eventTypes: ["repo-followup.repo.hourly", "repo-followup.other.hourly"],
				}),
			).toThrow("agree");
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor creation accepts canonical repository URL, SCP remote and local path forms", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-forms-"));
	const path = join(directory, "gateway.db");
	try {
		const store = await Store.open(path);
		try {
			const registry = new MonitorRegistry(store);
			for (const [label, canonicalRepository, expected] of [
				["url", "https://github.com/Acme/Clawhip.git", ":remote:github.com/acme/clawhip"],
				["scp", "git@github.com:Acme/Clawhip.git", ":remote:github.com/acme/clawhip"],
				["host", "github.com:Acme/Clawhip", ":remote:github.com/acme/clawhip"],
				["local", "/srv/repos/Acme/Clawhip", ":local:srv/repos/Acme/Clawhip"],
				["local-dot-segments", "/srv/repos/Acme/extra/../Clawhip", ":local:srv/repos/Acme/Clawhip"],
			] as const) {
				const record = registry.add(
					{
						name: `monitor-${label}`,
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: [`repo-followup.clawhip.${label}.hourly`],
						canonicalRepository,
					},
					{ canonicalRepositoryAuthority: true },
				);
				expect(record.canonicalRepository).toBe(expected);
				expect(store.monitors.row(record.monitorId)?.canonical_repository).toBe(expected);
			}
			const nested = registry.add(
				{
					name: "repo-followup-repo",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.repo.hourly"],
					canonicalRepository: "https://github.com/Group-A/Team/Repo.git",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(nested.canonicalRepository).toBe(":remote:github.com/group-a/team/repo");
			expect(store.monitors.row(nested.monitorId)?.canonical_repository).toBe(":remote:github.com/group-a/team/repo");
			expect(() =>
				registry.add(
					{
						name: "repo-followup-bad",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["repo-followup.bad.hourly"],
						canonicalRepository: "clawhip",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("canonicalRepository");
			expect(() =>
				registry.add(
					{
						name: "plain-monitor",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["plain.hourly"],
						canonicalRepository: "acme/clawhip",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("repo-followup");
			expect(() =>
				registry.add(
					{
						name: "repo-followup-other",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["repo-followup.other.hourly"],
						canonicalRepository: "acme/clawhip",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("agree");
			expect(() =>
				registry.add(
					{
						name: "repo-followup-clawhip",
						trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
						eventTypes: ["repo-followup.clawhip.hourly"],
						canonicalRepository: "acme/clawhip",
					},
					{ canonicalRepositoryAuthority: false },
				),
			).toThrow("operator authority");
			const bounded = registry.add(
				{
					name: "monitor-updatable",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.clawhip.hourly"],
					canonicalRepository: "acme/clawhip",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(() => updateWithCanonical(registry, bounded.monitorId, null)).toThrow("create a new monitor ID");
			expect(() => updateWithCanonical(registry, bounded.monitorId, "acme/other")).toThrow("immutable");
			expect(registry.update({ monitorId: bounded.monitorId, enabled: false })?.canonicalRepository).toBe(
				":remote:/acme/clawhip",
			);
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor canonical repository scope is immutable and not writable through update", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-immutable-"));
	const path = join(directory, "gateway.db");
	try {
		const store = await Store.open(path);
		try {
			const registry = new MonitorRegistry(store);
			const created = registry.add(
				{
					name: "repo-followup-repo",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.repo.hourly"],
					canonicalRepository: "https://github.com/org-a/repo.git",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(created.canonicalRepository).toBe(":remote:github.com/org-a/repo");
			expect(() => updateWithCanonical(registry, created.monitorId, "git@github.com:ORG-A/Repo.git")).toThrow(
				"create a new monitor ID",
			);
			expect(() => updateWithCanonical(registry, created.monitorId, "https://github.com/org-b/repo.git")).toThrow(
				"immutable",
			);
			expect(store.monitors.row(created.monitorId)?.canonical_repository).toBe(":remote:github.com/org-a/repo");
			expect(registry.update({ monitorId: created.monitorId, enabled: false })?.canonicalRepository).toBe(
				":remote:github.com/org-a/repo",
			);
			const rebound = registry.add(
				{
					name: "repo-followup-repo",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.repo.hourly"],
					canonicalRepository: "https://github.com/org-b/repo.git",
				},
				{ canonicalRepositoryAuthority: true },
			);
			expect(rebound.monitorId).not.toBe(created.monitorId);
			expect(rebound.canonicalRepository).toBe(":remote:github.com/org-b/repo");
			const legacy = registry.add({
				name: "repo-followup-other",
				trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
				eventTypes: ["repo-followup.other.hourly"],
			});
			expect(() => updateWithCanonical(registry, legacy.monitorId, "https://github.com/org-a/other.git")).toThrow(
				"immutable",
			);
			expect(store.monitors.row(legacy.monitorId)?.canonical_repository).toBeNull();
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
