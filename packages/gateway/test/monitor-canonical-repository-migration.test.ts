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
			expect(LATEST_SCHEMA_VERSION).toBe(69);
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
				reopenedRegistry.update(
					{
						monitorId: created.monitorId,
						canonicalRepository: "https://github.com/Acme/Clawhip.git",
					},
					{ canonicalRepositoryAuthority: true },
				),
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
			expect(bound.canonicalRepository).toBe("Remote:github.com/acme/clawhip");
			expect(reopened.monitors.row(bound.monitorId)?.canonical_repository).toBe("Remote:github.com/acme/clawhip");
			expect(() =>
				reopenedRegistry.update(
					{
						monitorId: bound.monitorId,
						canonicalRepository: "clawhip",
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("canonicalRepository");
			expect(() =>
				reopenedRegistry.update(
					{
						monitorId: bound.monitorId,
						canonicalRepository: null,
					},
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("cannot be cleared");
			expect(reopened.monitors.row(bound.monitorId)?.canonical_repository).toBe("Remote:github.com/acme/clawhip");
		} finally {
			reopened.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("repository identity keeps remote folding while separating local paths and file URLs", () => {
	expect(normalizeRepositoryIdentity("https://github.com/Acme/Clawhip.git")).toBe("Remote:github.com/acme/clawhip");
	expect(normalizeRepositoryIdentity("git@github.com:Acme/Clawhip.git")).toBe("Remote:github.com/acme/clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/Acme/Clawhip")).toBe("Local:srv/repositories/Acme/Clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/acme/clawhip")).toBe("Local:srv/repositories/acme/clawhip");
	expect(normalizeRepositoryIdentity("/srv/repositories/Acme/Clawhip")).not.toBe(
		normalizeRepositoryIdentity("/srv/repositories/acme/clawhip"),
	);
	const fileUpper = normalizeRepositoryIdentity("file:///srv/Acme/repo.git");
	const fileLower = normalizeRepositoryIdentity("file:///srv/acme/repo.git");
	expect(fileUpper).toBe("Local:srv/Acme/repo");
	expect(fileLower).toBe("Local:srv/acme/repo");
	expect(fileUpper).not.toBe(fileLower);
	expect(normalizeRepositoryIdentity(fileUpper!)).toBe(fileUpper);
	expect(fileUpper).toBe(normalizeRepositoryIdentity("/srv/Acme/repo"));
	const remoteWithLocalShape = normalizeRepositoryIdentity("https://host/srv/repo.git");
	expect(remoteWithLocalShape).toBe("Remote:host/srv/repo");
	expect(remoteWithLocalShape).not.toBe(normalizeRepositoryIdentity("/srv/repo"));
	// A remote path name that looks like the local kind prefix cannot alias a local path.
	expect(normalizeRepositoryIdentity("https://host/local:/srv/repo.git")).not.toBe(
		normalizeRepositoryIdentity("/srv/repo"),
	);
});

test("repository identity includes forge hosts, expands home and decodes file URLs", () => {
	expect(normalizeRepositoryIdentity("https://forge-b.example/acme/repo")).toBe("Remote:forge-b.example/acme/repo");
	expect(normalizeRepositoryIdentity("https://forge-b.example/acme/repo")).not.toBe(
		normalizeRepositoryIdentity("https://github.com/acme/repo"),
	);
	expect(repositoryIdentitiesMatch("https://forge-b.example/acme/repo", "https://github.com/acme/repo")).toBe(false);
	// Bare owner/repo tokens remain host-agnostic.
	expect(repositoryIdentitiesMatch("acme/repo", "https://github.com/acme/repo")).toBe(true);
	expect(repositoryIdentitiesMatch("https://github.com/acme/repo", "https://github.com/acme/repo")).toBe(true);

	const tilde = normalizeRepositoryIdentity("~/Acme/repo");
	expect(tilde).toBe(
		`Local:${homedir()
			.split(/[\\/]+/)
			.filter(Boolean)
			.join("/")}/Acme/repo`,
	);
	expect(tilde).toBe(normalizeRepositoryIdentity(join(homedir(), "Acme", "repo")));
	expect(repositoryPathMatchesIdentity(join(homedir(), "Acme", "repo"), tilde!)).toBe(true);

	const encodedFile = normalizeRepositoryIdentity("file:///srv/Acme%20Group/repo.git");
	expect(encodedFile).toBe(normalizeRepositoryIdentity("/srv/Acme Group/repo"));
	expect(encodedFile).toBe("Local:srv/Acme Group/repo");
	expect(repositoryPathMatchesIdentity("/srv/Acme Group/repo", encodedFile!)).toBe(true);
});

test("local repository identity paths compare in full while remote identities suffix-match", () => {
	const identity = normalizeRepositoryIdentity("/srv/repos/acme/repo")!;
	expect(identity).toBe("Local:srv/repos/acme/repo");
	expect(repositoryPathMatchesIdentity("/srv/repos/acme/repo", identity)).toBe(true);
	expect(repositoryPathMatchesIdentity("/tmp/srv/repos/acme/repo", identity)).toBe(false);
	const remote = normalizeRepositoryIdentity("https://github.com/acme/repo")!;
	expect(repositoryPathMatchesIdentity("/tmp/srv/repos/acme/repo", remote)).toBe(true);
});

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
				registry.update(
					{
						monitorId: created.monitorId,
						eventTypes: ["repo-followup.repo.hourly", "repo-followup.other.hourly"],
					},
					{ canonicalRepositoryAuthority: true },
				),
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
				["url", "https://github.com/Acme/Clawhip.git", "Remote:github.com/acme/clawhip"],
				["scp", "git@github.com:Acme/Clawhip.git", "Remote:github.com/acme/clawhip"],
				["host", "github.com:Acme/Clawhip", "Remote:github.com/acme/clawhip"],
				["local", "/srv/repos/Acme/Clawhip", "Local:srv/repos/Acme/Clawhip"],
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
			expect(nested.canonicalRepository).toBe("Remote:github.com/group-a/team/repo");
			expect(store.monitors.row(nested.monitorId)?.canonical_repository).toBe("Remote:github.com/group-a/team/repo");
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
			expect(() =>
				registry.update(
					{ monitorId: bounded.monitorId, canonicalRepository: null },
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("cannot be cleared");
			expect(() =>
				registry.update(
					{ monitorId: bounded.monitorId, canonicalRepository: "acme/other" },
					{ canonicalRepositoryAuthority: false },
				),
			).toThrow("operator authority");
			expect(() =>
				registry.update(
					{ monitorId: bounded.monitorId, canonicalRepository: "acme/other" },
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("agree");
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor canonical repository scope cannot be replaced under an existing monitor ID", async () => {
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
			expect(created.canonicalRepository).toBe("Remote:github.com/org-a/repo");
			expect(() =>
				registry.update(
					{ monitorId: created.monitorId, canonicalRepository: "https://github.com/org-b/repo.git" },
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("immutable");
			expect(store.monitors.row(created.monitorId)?.canonical_repository).toBe("Remote:github.com/org-a/repo");
			expect(
				registry.update(
					{ monitorId: created.monitorId, canonicalRepository: "git@github.com:ORG-A/Repo.git" },
					{ canonicalRepositoryAuthority: true },
				)?.canonicalRepository,
			).toBe("Remote:github.com/org-a/repo");
			const legacy = registry.add({
				name: "repo-followup-other",
				trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
				eventTypes: ["repo-followup.other.hourly"],
			});
			expect(() =>
				registry.update(
					{ monitorId: legacy.monitorId, canonicalRepository: "https://github.com/org-a/other.git" },
					{ canonicalRepositoryAuthority: true },
				),
			).toThrow("immutable");
			expect(store.monitors.row(legacy.monitorId)?.canonical_repository).toBeNull();
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
