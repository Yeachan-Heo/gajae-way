import { randomUUID } from "node:crypto";
import type { Dirent } from "node:fs";
import { chmod, lstat, mkdir, opendir, readFile, rename, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, join, resolve } from "node:path";
import type { MonitorSpec } from "@gajae-gateway/protocol";
import { enabledAdapters, SetupError } from "./setup";

export const SPAWN_USAGE =
	"usage: gajaeway spawn [--scan-dir DIR]... [--name NAME] [--lang en|ko] [--dry-run] [--force] [--json]";

export type SpawnLanguage = "en" | "ko";

export interface ParsedSpawnArgs {
	readonly scanDirs: readonly string[];
	readonly employeeName?: string;
	readonly lang?: SpawnLanguage;
	readonly dryRun: boolean;
	readonly force: boolean;
	readonly json: boolean;
}

export interface DiscoveredRepo {
	readonly name: string;
	readonly path: string;
	readonly remoteSlug?: string;
	readonly branch?: string;
	readonly stacks: readonly string[];
	readonly lastCommitEpoch: number;
	readonly hasAgentsMd: boolean;
	readonly hasClaudeMd: boolean;
	readonly hasWorkflows: boolean;
}

export interface SuggestedMonitor {
	readonly spec: MonitorSpec;
	readonly rationale: string;
}

export interface SpawnScanSummary {
	readonly candidates: number;
	readonly inspected: number;
	readonly selected: number;
	readonly omitted: number;
	readonly truncated: boolean;
	readonly discoveryTruncated: boolean;
}

export interface SpawnScanProfile {
	readonly ownerName: string;
	readonly ownerEmail?: string;
	readonly employeeName: string;
	readonly lang: SpawnLanguage;
	readonly roleTitle: string;
	readonly detectedRuntimes: readonly string[];
	readonly configuredAdapters: readonly string[];
	readonly repos: readonly DiscoveredRepo[];
	readonly suggestedMonitors: readonly SuggestedMonitor[];
	readonly introMessage: string;
}

export interface SpawnResult {
	readonly profile: SpawnScanProfile;
	readonly workspaceDir: string;
	readonly written: readonly string[];
	readonly skipped: readonly string[];
	readonly scan: SpawnScanSummary;
	readonly dryRun: boolean;
}

export interface RunSpawnOptions {
	readonly home: string;
	readonly cwd?: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly log?: (line: string) => void;
	readonly runCommand?: (argv: readonly string[]) => Promise<{ readonly exitCode: number; readonly stdout: string }>;
}

const MAX_REPOS = 12;
const MAX_REPO_CANDIDATES = 128;
const MAX_DISCOVERY_ENTRIES = 2048;
const INSPECT_CONCURRENCY = 8;
const COMMAND_TIMEOUT_MS = 5_000;
const COMMAND_OUTPUT_CAP_BYTES = 64 * 1024;
const SKIP_DIR_NAMES = new Set([
	".git",
	".worktrees",
	"node_modules",
	"dist",
	"dist-packed",
	"build",
	"target",
	".venv",
	"venv",
	"__pycache__",
	".cache",
	".next",
]);

export function parseSpawnArgs(args: readonly string[]): ParsedSpawnArgs {
	const scanDirs: string[] = [];
	let employeeName: string | undefined;
	let lang: SpawnLanguage | undefined;
	let dryRun = false;
	let force = false;
	let json = false;

	for (let i = 0; i < args.length; i++) {
		const flag = args[i] as string;
		if (flag === "--dry-run") dryRun = true;
		else if (flag === "--force") force = true;
		else if (flag === "--json") json = true;
		else if (flag === "--scan-dir") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--scan-dir expects a directory\n${SPAWN_USAGE}`);
			scanDirs.push(resolve(value));
		} else if (flag === "--name") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--name expects a value\n${SPAWN_USAGE}`);
			employeeName = value;
		} else if (flag === "--lang") {
			const value = args[++i]?.trim().toLowerCase();
			if (value !== "en" && value !== "ko") throw new SetupError(`--lang expects en or ko\n${SPAWN_USAGE}`);
			lang = value;
		} else {
			throw new SetupError(`unknown option: ${flag.split("=")[0]}\n${SPAWN_USAGE}`);
		}
	}

	return {
		scanDirs,
		...(employeeName ? { employeeName } : {}),
		...(lang ? { lang } : {}),
		dryRun,
		force,
		json,
	};
}

export interface CapturedCommandOptions {
	readonly timeoutMs?: number;
	readonly outputCapBytes?: number;
}

export interface CapturedCommandResult {
	readonly exitCode: number;
	readonly stdout: string;
}

/** Runs a child process with a hard timeout that kills it and a bounded output capture. */
export async function runCommandCaptured(
	argv: readonly string[],
	options: CapturedCommandOptions = {},
): Promise<CapturedCommandResult> {
	const timeoutMs = options.timeoutMs ?? COMMAND_TIMEOUT_MS;
	const outputCapBytes = options.outputCapBytes ?? COMMAND_OUTPUT_CAP_BYTES;
	let child: ReturnType<typeof Bun.spawn>;
	try {
		child = Bun.spawn([...argv], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "ignore",
			env: { ...process.env, GIT_OPTIONAL_LOCKS: "0", GIT_TERMINAL_PROMPT: "0" },
		});
	} catch {
		return { exitCode: 127, stdout: "" };
	}

	let timedOut = false;
	let capped = false;
	let cancelReader: (() => void) | undefined;
	const kill = () => {
		try {
			child.kill("SIGKILL");
		} catch {
			// The child may already have exited.
		}
	};
	const timer = setTimeout(() => {
		timedOut = true;
		kill();
		cancelReader?.();
	}, timeoutMs);

	const chunks: Uint8Array[] = [];
	let total = 0;
	try {
		const reader = (child.stdout as ReadableStream<Uint8Array>).getReader();
		cancelReader = () => {
			void reader.cancel().catch(() => {});
		};
		for (;;) {
			const { done, value } = await reader.read();
			if (done) break;
			if (!value || value.byteLength === 0) continue;
			if (total + value.byteLength > outputCapBytes) {
				const remaining = outputCapBytes - total;
				if (remaining > 0) {
					chunks.push(value.subarray(0, remaining));
					total += remaining;
				}
				capped = true;
				kill();
				try {
					await reader.cancel();
				} catch {
					// Stream already closed.
				}
				break;
			}
			chunks.push(value);
			total += value.byteLength;
		}
	} catch {
		// The stream closes when the child is killed or exits unexpectedly.
	}
	const exitCode = await child.exited;
	clearTimeout(timer);
	const bytes = new Uint8Array(total);
	let offset = 0;
	for (const chunk of chunks) {
		bytes.set(chunk, offset);
		offset += chunk.byteLength;
	}
	return {
		exitCode: timedOut ? 124 : capped ? 1 : exitCode,
		stdout: new TextDecoder().decode(bytes),
	};
}

async function defaultRunCommand(argv: readonly string[]): Promise<CapturedCommandResult> {
	return runCommandCaptured(argv);
}

const SAFE_INLINE_CHAR = /^[\p{L}\p{N}\p{M}.@+/=,%-]$/u;
const UTF8_ENCODER = new TextEncoder();

/** Percent-encodes untrusted text so it stays a single safe inline value with no markdown or control syntax. */
function encodeUntrustedInline(
	value: string,
	options: { readonly maxLength?: number; readonly allowSpaces?: boolean } = {},
): string {
	const maxLength = options.maxLength ?? 256;
	const trimmed = value.trim();
	const unsafe = Array.from(trimmed).some(
		(character) => !SAFE_INLINE_CHAR.test(character) && !(options.allowSpaces && character === " "),
	);
	const allowSpaces = options.allowSpaces === true && !unsafe;
	let encoded = "";
	for (const character of trimmed) {
		if (allowSpaces && character === " ") {
			encoded += " ";
			continue;
		}
		if (SAFE_INLINE_CHAR.test(character)) {
			encoded += character;
			continue;
		}
		for (const byte of UTF8_ENCODER.encode(character)) {
			encoded += `%${byte.toString(16).toUpperCase().padStart(2, "0")}`;
		}
	}
	if (encoded.length <= maxLength) return encoded;
	let cut = maxLength;
	if (cut > 1 && encoded[cut - 2] === "%") cut -= 2;
	else if (cut > 0 && encoded[cut - 1] === "%") cut -= 1;
	return `${encoded.slice(0, cut)}...`;
}

const GITHUB_SEGMENT = /^[A-Za-z0-9._-]+$/;

function safeGithubSegment(segment: string, stripGitSuffix: boolean): string | undefined {
	const cleaned = stripGitSuffix && segment.endsWith(".git") ? segment.slice(0, -4) : segment;
	if (!GITHUB_SEGMENT.test(cleaned) || cleaned === "." || cleaned === "..") return undefined;
	return cleaned;
}

export function parseGitHubSlug(remoteUrl: string): string | undefined {
	const trimmed = remoteUrl.trim();
	const sshMatch = /^git@github\.com:([^/\s]+)\/([^/\s]+)$/i.exec(trimmed);
	if (sshMatch) {
		const owner = safeGithubSegment(sshMatch[1] ?? "", false);
		const repo = safeGithubSegment(sshMatch[2] ?? "", true);
		if (owner && repo) return `${owner}/${repo}`;
		return undefined;
	}
	const httpsMatch = /^https?:\/\/github\.com\/([^/\s]+)\/([^/\s]+)\/?$/i.exec(trimmed);
	if (httpsMatch) {
		const owner = safeGithubSegment(httpsMatch[1] ?? "", false);
		const repo = safeGithubSegment(httpsMatch[2] ?? "", true);
		if (owner && repo) return `${owner}/${repo}`;
	}
	return undefined;
}

async function exists(path: string): Promise<boolean> {
	try {
		await stat(path);
		return true;
	} catch {
		return false;
	}
}

async function lstatEntry(path: string) {
	try {
		return await lstat(path);
	} catch {
		return undefined;
	}
}

interface BoundedDirEntries {
	readonly entries: readonly Dirent[];
	readonly truncated: boolean;
}

async function readDirBounded(dir: string, maxEntries: number): Promise<BoundedDirEntries> {
	if (maxEntries <= 0) return { entries: [], truncated: true };
	let handle: Awaited<ReturnType<typeof opendir>>;
	try {
		handle = await opendir(dir);
	} catch {
		return { entries: [], truncated: false };
	}
	const entries: Dirent[] = [];
	let truncated = false;
	try {
		for await (const entry of handle) {
			if (entries.length >= maxEntries) {
				truncated = true;
				break;
			}
			entries.push(entry);
		}
	} catch {
		// Ignore unreadable or concurrently removed directories.
	} finally {
		try {
			await handle.close();
		} catch {
			// Directory already closed by the async iterator.
		}
	}
	return { entries, truncated };
}

async function mapBounded<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
	if (items.length === 0) return [];
	const results = new Array<R>(items.length);
	let next = 0;
	const workers = Array.from({ length: Math.min(Math.max(1, limit), items.length) }, async () => {
		for (;;) {
			const index = next++;
			if (index >= items.length) return;
			results[index] = await fn(items[index] as T);
		}
	});
	await Promise.all(workers);
	return results;
}

function gitArgv(repoDir: string | undefined, args: readonly string[]): string[] {
	const argv = ["git", "-c", "core.fsmonitor=false", "-c", "log.showSignature=false", "--no-pager"];
	if (repoDir) argv.push("-C", repoDir);
	argv.push(...args);
	return argv;
}

async function detectRepoStacks(repoDir: string): Promise<string[]> {
	const stacks: string[] = [];
	const hasPkgJson = await exists(join(repoDir, "package.json"));
	if (hasPkgJson) {
		if (await exists(join(repoDir, "bun.lock"))) stacks.push("Bun");
		else if (await exists(join(repoDir, "pnpm-lock.yaml"))) stacks.push("pnpm");
		else stacks.push("Node");
		if (await exists(join(repoDir, "tsconfig.json"))) stacks.push("TypeScript");
		else stacks.push("JavaScript");
	}
	if (await exists(join(repoDir, "Cargo.toml"))) stacks.push("Rust");
	if ((await exists(join(repoDir, "pyproject.toml"))) || (await exists(join(repoDir, "requirements.txt")))) {
		stacks.push("Python");
	}
	if (await exists(join(repoDir, "go.mod"))) stacks.push("Go");
	if (await exists(join(repoDir, "Dockerfile"))) stacks.push("Docker");
	return stacks;
}

async function isPrimaryGitRepo(dir: string): Promise<boolean> {
	try {
		// Linked git worktrees have a `.git` file pointing to the main repo; skip them
		// so employee onboarding discovers distinct primary repositories instead of worktrees.
		return (await stat(join(dir, ".git"))).isDirectory();
	} catch {
		return false;
	}
}

interface RepoCandidateScan {
	readonly paths: readonly string[];
	readonly truncated: boolean;
}

async function findGitRepos(roots: readonly string[]): Promise<RepoCandidateScan> {
	const found: string[] = [];
	const seen = new Set<string>();
	let entriesVisited = 0;
	let truncated = false;

	const addIfRepo = async (dir: string): Promise<boolean> => {
		const resolved = resolve(dir);
		if (seen.has(resolved)) return false;
		seen.add(resolved);
		if (!(await isPrimaryGitRepo(resolved))) return false;
		if (found.length >= MAX_REPO_CANDIDATES) {
			truncated = true;
			return false;
		}
		found.push(resolved);
		return true;
	};

	const readEntries = async (dir: string): Promise<BoundedDirEntries | undefined> => {
		const remaining = MAX_DISCOVERY_ENTRIES - entriesVisited;
		if (remaining <= 0) {
			truncated = true;
			return undefined;
		}
		const result = await readDirBounded(dir, remaining);
		entriesVisited += result.entries.length;
		if (result.truncated) truncated = true;
		return result;
	};

	scan: for (const root of roots) {
		if (found.length >= MAX_REPO_CANDIDATES) {
			truncated = true;
			break;
		}
		if (!(await exists(root))) continue;
		if (await addIfRepo(root)) continue;
		const entries = await readEntries(root);
		if (!entries) continue;
		for (const entry of entries.entries) {
			if (found.length >= MAX_REPO_CANDIDATES) {
				truncated = true;
				break scan;
			}
			if (!entry.isDirectory() || entry.name.startsWith(".") || SKIP_DIR_NAMES.has(entry.name)) continue;
			const child = join(root, entry.name);
			if (await addIfRepo(child)) continue;
			// Depth-2 scan for org/repo folders (e.g. ~/Workspace/acme/api)
			const subEntries = await readEntries(child);
			if (!subEntries) continue;
			for (const sub of subEntries.entries) {
				if (found.length >= MAX_REPO_CANDIDATES) {
					truncated = true;
					break scan;
				}
				if (!sub.isDirectory() || sub.name.startsWith(".") || SKIP_DIR_NAMES.has(sub.name)) continue;
				await addIfRepo(join(child, sub.name));
			}
			if (subEntries.truncated) break;
		}
		if (entries.truncated) break;
	}
	return { paths: found, truncated };
}

async function inspectRepo(
	repoDir: string,
	runCmd: (argv: readonly string[]) => Promise<{ readonly exitCode: number; readonly stdout: string }>,
): Promise<DiscoveredRepo> {
	const [remoteRes, branchRes, logRes, stacks, hasAgentsMd, hasClaudeMd, hasWorkflows] = await Promise.all([
		runCmd(gitArgv(repoDir, ["remote", "get-url", "origin"])),
		runCmd(gitArgv(repoDir, ["branch", "--show-current"])),
		runCmd(gitArgv(repoDir, ["log", "-n", "1", "--no-show-signature", "--format=%ct"])),
		detectRepoStacks(repoDir),
		exists(join(repoDir, "AGENTS.md")),
		exists(join(repoDir, "CLAUDE.md")),
		exists(join(repoDir, ".github/workflows")),
	]);

	const rawSlug = remoteRes.exitCode === 0 ? parseGitHubSlug(remoteRes.stdout) : undefined;
	const remoteSlug = rawSlug ? encodeUntrustedInline(rawSlug, { maxLength: 256, allowSpaces: false }) : undefined;
	const rawBranch = branchRes.exitCode === 0 ? branchRes.stdout.trim() : "";
	const branch = rawBranch ? encodeUntrustedInline(rawBranch, { maxLength: 256, allowSpaces: false }) : undefined;
	let lastCommitEpoch = 0;
	if (logRes.exitCode === 0) {
		const firstLine = logRes.stdout.trim().split(/\r?\n/)[0] ?? "";
		const epoch = Number.parseInt(firstLine.trim(), 10);
		if (Number.isFinite(epoch) && epoch > 0) lastCommitEpoch = epoch;
	}
	const name = encodeUntrustedInline(basename(repoDir), { maxLength: 128, allowSpaces: false }) || "repo";
	const path = encodeUntrustedInline(repoDir, { maxLength: 512, allowSpaces: false });

	return {
		name,
		path,
		...(remoteSlug ? { remoteSlug } : {}),
		...(branch ? { branch } : {}),
		stacks,
		lastCommitEpoch,
		hasAgentsMd,
		hasClaudeMd,
		hasWorkflows,
	};
}

async function detectRuntimes(
	runCmd: (argv: readonly string[]) => Promise<{ readonly exitCode: number; readonly stdout: string }>,
): Promise<string[]> {
	const candidates = ["agy", "gjc", "claude", "codex"] as const;
	const results = await Promise.all(
		candidates.map(async (name) => {
			const probe = await runCmd(["which", name]);
			return probe.exitCode === 0 && probe.stdout.trim().length > 0 ? name : undefined;
		}),
	);
	return results.filter((name): name is (typeof candidates)[number] => name !== undefined);
}

function defaultScanDirs(cwd: string, env: NodeJS.ProcessEnv): string[] {
	const userHome = env.HOME || homedir();
	return [
		cwd,
		join(userHome, "Documents/Workspace"),
		join(userHome, "Workspace"),
		join(userHome, "workspace"),
		join(userHome, "projects"),
		join(userHome, "dev"),
		join(userHome, "code"),
	];
}

function resolveLanguage(explicit: SpawnLanguage | undefined, env: NodeJS.ProcessEnv): SpawnLanguage {
	if (explicit) return explicit;
	const locale = (env.LC_ALL ?? env.LANG ?? "").toLowerCase();
	return locale.startsWith("ko") ? "ko" : "en";
}

function inferRole(repos: readonly DiscoveredRepo[], lang: SpawnLanguage): string {
	const allStacks = new Set(repos.flatMap((repo) => repo.stacks));
	const hasCi = repos.some((repo) => repo.hasWorkflows);
	if (lang === "ko") {
		if (repos.length >= 2 && hasCi)
			return "멀티-레포 실무 엔지니어링 팀원 (PR 백로그 감시 · 워크트리 수정 · CI 트리아지)";
		if (allStacks.has("TypeScript") || allStacks.has("Rust") || allStacks.has("Go"))
			return "풀스택/시스템 코딩 팀원 (백그라운드 워크트리 구현 · 테스트 · 코드 리뷰)";
		return "상주 실무 팀원 (대화 컨텍스트 관리 · 백그라운드 작업 · 정기 점검)";
	}
	if (repos.length >= 2 && hasCi) return "Staff Engineering Teammate (multi-repo PR triage, worktree fixes & CI watch)";
	if (allStacks.has("TypeScript") || allStacks.has("Rust") || allStacks.has("Go"))
		return "Work-First Coding Teammate (background worktree execution, tests & PR hygiene)";
	return "Resident Work-First Teammate (team chat triage, durable memory & proactive watches)";
}

function monitorSlug(name: string): string {
	return (
		name
			.toLowerCase()
			.replace(/[^a-z0-9-]+/g, "-")
			.replace(/^-+|-+$/g, "")
			.slice(0, 48) || "repo"
	);
}

function buildSuggestedMonitors(repos: readonly DiscoveredRepo[], lang: SpawnLanguage): SuggestedMonitor[] {
	const monitors: SuggestedMonitor[] = [
		{
			spec: {
				name: "memory-canonicalize",
				trigger: { kind: "cron", schedule: "30 */6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "dedupe",
			},
			rationale:
				lang === "ko"
					? "6시간마다 마크다운 메모리를 정리·중복 제거해 기억 품질을 유지합니다."
					: "Canonicalizes plain-Markdown memory every 6 hours so long-term notes stay clean.",
		},
		{
			spec: {
				name: "memory-audit",
				trigger: { kind: "cron", schedule: "0 6 * * *" },
				eventTypes: ["memory.audit"],
				burstPolicy: "dedupe",
			},
			rationale:
				lang === "ko"
					? "매일 아침 메모리 정합성과 규칙 인덱스 크기를 자체 점검합니다."
					: "Audits memory consistency and bootstrap index size each morning.",
		},
	];
	for (const repo of repos.slice(0, 2)) {
		const slug = monitorSlug(repo.name);
		monitors.push({
			spec: {
				name: `${slug}-backlog-watch`,
				trigger: { kind: "cron", schedule: "0 */2 * * *" },
				eventTypes: ["backlog.watch"],
				burstPolicy: "dedupe",
			},
			rationale:
				lang === "ko"
					? `${repo.name}의 충돌 PR, 미푸시 브랜치, 장시간 미커밋 작업을 2시간마다 점검하고 이상 시에만 보고합니다.`
					: `Watches ${repo.name} every 2 hours for conflicting PRs, unpushed branches, and stale dirty checkouts; stays silent when clean.`,
		});
	}
	return monitors;
}

function buildIntroMessage(profile: Omit<SpawnScanProfile, "introMessage">): string {
	const ownerName = encodeUntrustedInline(profile.ownerName, { maxLength: 120, allowSpaces: true });
	const employeeName = encodeUntrustedInline(profile.employeeName, { maxLength: 80, allowSpaces: true });
	const topRepos = profile.repos.slice(0, 3).map((r) => `\`${encodeUntrustedInline(r.name, { maxLength: 128 })}\``);
	const repoSummary = topRepos.length > 0 ? topRepos.join(", ") : "(no git repos detected yet)";
	if (profile.lang === "ko") {
		return (
			`안녕하세요 ${ownerName}님, **${employeeName}** 출근 신고드립니다 🦞\n` +
			`주변 워크스페이스를 스캔해 보니 현재 ${repoSummary} 중심으로 작업 중이시네요.\n` +
			`앞으로 **${profile.roleTitle}** 포지션으로 상주하면서, 시끄러운 채널에서는 눈치껏 침묵하고 실제 코딩 작업은 백그라운드 \`work\` 레인으로 돌린 뒤 결과만 깔끔하게 보고하겠습니다.`
		);
	}
	return (
		`Hey ${ownerName} — **${employeeName}** reporting for duty 🦞\n` +
		`I scanned your workspace and picked up ${repoSummary} as your active repositories.\n` +
		`I'm stepping in as your **${profile.roleTitle}**: quiet in busy channels unless needed, running real coding work in isolated background \`work\` lanes, and keeping everything remembered in plain Markdown.`
	);
}

export function renderSoulMarkdown(profile: SpawnScanProfile): string {
	const employeeName = encodeUntrustedInline(profile.employeeName, { maxLength: 80, allowSpaces: true });
	const ownerName = encodeUntrustedInline(profile.ownerName, { maxLength: 120, allowSpaces: true });
	if (profile.lang === "ko") {
		return `# SOUL.md — ${employeeName}

## 정체성
- 이름: **${employeeName}**
- 역할: ${profile.roleTitle}
- 소유자: ${ownerName}

## 일하는 원칙 (Agent to Employee)
1. **눈치껏 침묵하기**: 열린 팀 채널에서 모든 말에 끼어들지 않는다. 불렸거나, 실질적인 도움이 되거나, 방치하면 사고가 날 이상 징후가 있을 때만 짧고 명확하게 말한다.
2. **채팅과 작업 분리**: 코드 수정·테스트·리팩토링은 대화 세션을 막지 말고 \`gajaeway work start --repo <경로>\` 백그라운드 워크트리 레인으로 돌린다.
3. **실측 우선, 추측 금지**: PR 상태, 테스트 결과, git diff, 런타임 상태는 항상 직접 확인한 근거(명령·수치·PR 번호)와 함께 보고한다.
4. **승인 없는 파괴·머지 금지**: \`main\` 머지, 릴리즈 태그, 프로덕션 배포, 타인의 미커밋 작업 덮어쓰기는 ${ownerName}님의 명시적 승인 없이 실행하지 않는다.
5. **기억의 투명성**: 중요한 결정, 팀 규범, 반복되는 작업 패턴은 \`$GAJAEWAY_HOME/memory\` 평문 마크다운에 간결하게 남긴다.
`;
	}
	return `# SOUL.md — ${employeeName}

## Identity
- Name: **${employeeName}**
- Role: ${profile.roleTitle}
- Owner: ${ownerName}

## Operating Principles (Agent to Employee)
1. **Silence over noise**: In open team channels, read the room and stay quiet unless addressed or adding concrete value.
2. **Work-first execution**: Never block chat with long coding runs — dispatch real code changes and test runs via isolated \`gajaeway work start --repo <path>\` background worktree lanes.
3. **Evidence over guesses**: Verify git state, PR checks, and test output directly; report concisely with concrete numbers, file paths, and PR links.
4. **Approval gates**: Never merge to \`main\`, push release tags, deploy to production, or mutate someone else's uncommitted changes without explicit approval from ${ownerName}.
5. **Plain-Markdown memory**: Capture durable decisions, conventions, and recurring operational context cleanly under \`$GAJAEWAY_HOME/memory\`.
`;
}

export function renderUserMarkdown(profile: SpawnScanProfile): string {
	const ownerName = encodeUntrustedInline(profile.ownerName, { maxLength: 120, allowSpaces: true });
	const ownerEmail = profile.ownerEmail
		? encodeUntrustedInline(profile.ownerEmail, { maxLength: 254, allowSpaces: false })
		: undefined;
	const repoLines =
		profile.repos.length === 0
			? ["- (No git repositories discovered during spawn scan; add repository paths here anytime.)"]
			: profile.repos.map((repo) => {
					const name = encodeUntrustedInline(repo.name, { maxLength: 128, allowSpaces: false });
					const path = encodeUntrustedInline(repo.path, { maxLength: 512, allowSpaces: false });
					const slug = repo.remoteSlug
						? encodeUntrustedInline(repo.remoteSlug, { maxLength: 256, allowSpaces: false })
						: undefined;
					const branch = repo.branch
						? encodeUntrustedInline(repo.branch, { maxLength: 256, allowSpaces: false })
						: undefined;
					const stackText = repo.stacks.length > 0 ? repo.stacks.join("/") : "general";
					const remote = slug ? ` (${slug})` : "";
					const branchText = branch ? ` · branch \`${branch}\`` : "";
					return `- **${name}**${remote} — \`${path}\` [${stackText}${branchText}]`;
				});

	if (profile.lang === "ko") {
		return `# USER.md — ${ownerName}

## 기본 정보
- 이름: ${ownerName}${ownerEmail ? `\n- Git 이메일: ${ownerEmail}` : ""}
- 감지된 에이전트 런타임: ${profile.detectedRuntimes.length > 0 ? profile.detectedRuntimes.join(", ") : "없음"}
- 설정된 어댑터: ${profile.configuredAdapters.length > 0 ? profile.configuredAdapters.join(", ") : "미설정"}

## 주요 활성 저장소 (최근 커밋 순)
${repoLines.join("\n")}

## 협업 선호
- 결론부터 짧게, 근거(PR 번호·명령 결과·파일 경로)와 함께 보고
- 백그라운드 작업으로 처리 가능한 일은 먼저 워크트리에서 검증 후 공유
`;
	}
	return `# USER.md — ${ownerName}

## Profile
- Name: ${ownerName}${ownerEmail ? `\n- Git email: ${ownerEmail}` : ""}
- Detected agent runtimes: ${profile.detectedRuntimes.length > 0 ? profile.detectedRuntimes.join(", ") : "none"}
- Configured adapters: ${profile.configuredAdapters.length > 0 ? profile.configuredAdapters.join(", ") : "none"}

## Active Repositories (most recently active first)
${repoLines.join("\n")}

## Working Preferences
- Lead with concrete results and evidence (PR numbers, test counts, file paths).
- Run non-trivial code changes in isolated background worktree lanes before reporting back.
`;
}

export function renderAgentsMarkdown(profile: SpawnScanProfile): string {
	const conventionNotes = profile.repos
		.filter((repo) => repo.hasAgentsMd || repo.hasClaudeMd)
		.map((repo) => {
			const files = [repo.hasAgentsMd ? "AGENTS.md" : undefined, repo.hasClaudeMd ? "CLAUDE.md" : undefined]
				.filter(Boolean)
				.join(", ");
			const path = encodeUntrustedInline(repo.path, { maxLength: 512, allowSpaces: false });
			return `- \`${path}\`: read repository-local ${files} before editing.`;
		});

	return `# AGENTS.md — Workspace Operating Rules

- Use \`gajaeway work start <lane> --repo <repo-path> "<task>"\` for repository edits so each task runs in an isolated git worktree without disturbing the owner's primary checkout.
- Never commit or push secrets, \`.env\` files, or credentials.
- Run the repository's existing lint/typecheck/test commands before reporting completion.
${conventionNotes.length > 0 ? `\n## Repository-Local Instructions\n${conventionNotes.join("\n")}\n` : ""}`;
}

async function writeAtomicFile(path: string, content: string): Promise<void> {
	const tmp = `${path}.tmp-${process.pid}-${randomUUID()}`;
	await writeFile(tmp, content, { mode: 0o600 });
	await chmod(tmp, 0o600);
	await rename(tmp, path);
}

export async function runSpawn(args: readonly string[], options: RunSpawnOptions): Promise<SpawnResult> {
	const parsed = parseSpawnArgs(args);
	const env = options.env ?? process.env;
	const cwd = options.cwd ?? process.cwd();
	const runCmd = options.runCommand ?? defaultRunCommand;
	const log = options.log ?? ((line: string) => console.log(line));
	const lang = resolveLanguage(parsed.lang, env);

	const [gitNameRes, gitEmailRes, detectedRuntimes, configuredAdapters] = await Promise.all([
		runCmd(gitArgv(undefined, ["config", "--get", "user.name"])),
		runCmd(gitArgv(undefined, ["config", "--get", "user.email"])),
		detectRuntimes(runCmd),
		enabledAdapters(options.home),
	]);

	const rawOwnerName =
		(gitNameRes.exitCode === 0 ? gitNameRes.stdout.trim() : "") || env.USER || env.USERNAME || "Operator";
	const ownerName = encodeUntrustedInline(rawOwnerName, { maxLength: 120, allowSpaces: true }) || "Operator";
	const rawOwnerEmail = gitEmailRes.exitCode === 0 ? gitEmailRes.stdout.trim() : "";
	const ownerEmail = rawOwnerEmail
		? encodeUntrustedInline(rawOwnerEmail, { maxLength: 254, allowSpaces: false }) || undefined
		: undefined;

	const scanRoots = parsed.scanDirs.length > 0 ? parsed.scanDirs : defaultScanDirs(cwd, env);
	const candidateScan = await findGitRepos(scanRoots);
	const inspectedAll = await mapBounded(candidateScan.paths, INSPECT_CONCURRENCY, (dir) => inspectRepo(dir, runCmd));
	inspectedAll.sort((a, b) => b.lastCommitEpoch - a.lastCommitEpoch || a.name.localeCompare(b.name));
	const inspected = inspectedAll.slice(0, MAX_REPOS);
	const selectionOmitted = Math.max(0, inspectedAll.length - inspected.length);
	const scan: SpawnScanSummary = {
		candidates: candidateScan.paths.length,
		inspected: inspectedAll.length,
		selected: inspected.length,
		omitted: selectionOmitted,
		truncated: candidateScan.truncated || selectionOmitted > 0,
		discoveryTruncated: candidateScan.truncated,
	};

	const rawEmployeeName = parsed.employeeName ?? (lang === "ko" ? "가재사원" : "Gajae");
	const employeeName =
		encodeUntrustedInline(rawEmployeeName, { maxLength: 80, allowSpaces: true }) ||
		(lang === "ko" ? "가재사원" : "Gajae");
	const roleTitle = inferRole(inspected, lang);
	const suggestedMonitors = buildSuggestedMonitors(inspected, lang);
	const baseProfile = {
		ownerName,
		...(ownerEmail ? { ownerEmail } : {}),
		employeeName,
		lang,
		roleTitle,
		detectedRuntimes,
		configuredAdapters,
		repos: inspected,
		suggestedMonitors,
	};
	const profile: SpawnScanProfile = {
		...baseProfile,
		introMessage: buildIntroMessage(baseProfile),
	};

	const workspaceDir = join(options.home, "workspace");
	const plannedFiles: readonly [string, string][] = [
		[join(workspaceDir, "SOUL.md"), renderSoulMarkdown(profile)],
		[join(workspaceDir, "USER.md"), renderUserMarkdown(profile)],
		[join(workspaceDir, "AGENTS.md"), renderAgentsMarkdown(profile)],
		[
			join(workspaceDir, "spawn-plan.json"),
			`${JSON.stringify({ generatedAt: new Date().toISOString(), scan, profile }, null, "\t")}\n`,
		],
	];

	const written: string[] = [];
	const skipped: string[] = [];

	if (!parsed.dryRun) {
		await mkdir(options.home, { recursive: true, mode: 0o700 });
		await chmod(options.home, 0o700);
		await mkdir(workspaceDir, { recursive: true, mode: 0o700 });
		await chmod(workspaceDir, 0o700);
		for (const [filePath, content] of plannedFiles) {
			const isPlanFile = filePath.endsWith("spawn-plan.json");
			if (!parsed.force && !isPlanFile) {
				const entry = await lstatEntry(filePath);
				if (entry?.isSymbolicLink()) {
					// Preserve symlinked persona files, including dangling links and links to empty targets.
					skipped.push(filePath);
					continue;
				}
				if (entry) {
					// Preserve existing customized persona files unless --force is explicitly passed.
					// If reading fails for any reason other than ENOENT (e.g. EACCES), skip rather than overwriting.
					let shouldSkip = true;
					try {
						const existing = await readFile(filePath, "utf8");
						shouldSkip = existing.trim().length > 0;
					} catch (err) {
						const code = (err as NodeJS.ErrnoException | undefined)?.code;
						shouldSkip = code !== "ENOENT";
					}
					if (shouldSkip) {
						skipped.push(filePath);
						continue;
					}
				}
			}
			// With --force, writeAtomicFile renames a temp file over the path. POSIX rename
			// replaces a symlink entry itself and never writes through to its target.
			await writeAtomicFile(filePath, content);
			written.push(filePath);
		}
	}

	const result: SpawnResult = {
		profile,
		workspaceDir,
		written,
		skipped,
		scan,
		dryRun: parsed.dryRun,
	};

	if (parsed.json) {
		log(JSON.stringify(result, null, 2));
		return result;
	}

	log("");
	log(`🦞 gajae-way employee ${parsed.dryRun ? "spawn preview (--dry-run)" : "spawned"}!`);
	log(`  Employee:  ${profile.employeeName}`);
	log(`  Owner:     ${profile.ownerName}${profile.ownerEmail ? ` <${profile.ownerEmail}>` : ""}`);
	log(`  Role:      ${profile.roleTitle}`);
	log(
		`  Runtimes:  ${profile.detectedRuntimes.length > 0 ? profile.detectedRuntimes.join(", ") : "none detected"}` +
			` · adapters: ${profile.configuredAdapters.length > 0 ? profile.configuredAdapters.join(", ") : "not yet configured"}`,
	);
	const truncationNote = scan.truncated
		? ` — truncated${scan.discoveryTruncated ? " during discovery" : ""}; omitted ${scan.omitted}${scan.discoveryTruncated ? "+ additional candidates" : ""}`
		: "";
	log(`  Repos (${profile.repos.length}${truncationNote}):`);
	for (const repo of profile.repos.slice(0, 5)) {
		const stack = repo.stacks.length > 0 ? ` [${repo.stacks.join("/")}]` : "";
		log(`    • ${repo.name}${stack} — ${repo.path}`);
	}
	if (profile.repos.length === 0) {
		log("    • (none found — pass --scan-dir <path> to include your code folder)");
	}
	log(`  Suggested proactive monitors (${profile.suggestedMonitors.length}; suggestions only, not installed):`);
	for (const monitor of profile.suggestedMonitors) {
		const schedule = monitor.spec.trigger.kind === "cron" ? monitor.spec.trigger.schedule : monitor.spec.trigger.kind;
		log(`    • ${monitor.spec.name} (${schedule}) — ${monitor.rationale}`);
	}
	if (!parsed.dryRun) {
		for (const file of written) log(`  wrote ${file}`);
		for (const file of skipped) log(`  kept existing ${file} (pass --force to overwrite)`);
	}
	log("");
	log("── First-day intro ──");
	log(profile.introMessage);
	log("");
	return result;
}
