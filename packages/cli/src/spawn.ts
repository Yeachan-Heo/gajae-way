import { randomUUID } from "node:crypto";
import { chmod, mkdir, readdir, readFile, rename, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, join, resolve } from "node:path";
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
	readonly recentCommits: readonly string[];
	readonly lastCommitEpoch: number;
	readonly dirtyCount: number;
	readonly hasAgentsMd: boolean;
	readonly hasClaudeMd: boolean;
	readonly hasWorkflows: boolean;
}

export interface SuggestedMonitor {
	readonly name: string;
	readonly schedule: string;
	readonly eventType: string;
	readonly repoPath?: string;
	readonly repoSlug?: string;
	readonly rationale: string;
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

async function defaultRunCommand(
	argv: readonly string[],
): Promise<{ readonly exitCode: number; readonly stdout: string }> {
	try {
		const child = Bun.spawn([...argv], { stdin: "ignore", stdout: "pipe", stderr: "ignore" });
		const [stdout, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
		return { exitCode, stdout };
	} catch {
		return { exitCode: 127, stdout: "" };
	}
}

export function parseGitHubSlug(remoteUrl: string): string | undefined {
	const trimmed = remoteUrl.trim();
	const sshMatch = /^git@github\.com:([^/]+\/[^/]+?)(?:\.git)?$/i.exec(trimmed);
	if (sshMatch?.[1]) return sshMatch[1];
	const httpsMatch = /^https?:\/\/github\.com\/([^/]+\/[^/]+?)(?:\.git)?\/?$/i.exec(trimmed);
	if (httpsMatch?.[1]) return httpsMatch[1];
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

async function findGitRepos(roots: readonly string[]): Promise<string[]> {
	const found: string[] = [];
	const seen = new Set<string>();

	const addIfRepo = async (dir: string): Promise<boolean> => {
		const resolved = resolve(dir);
		if (seen.has(resolved)) return false;
		if (!(await isPrimaryGitRepo(resolved))) return false;
		seen.add(resolved);
		found.push(resolved);
		return true;
	};

	for (const root of roots) {
		if (found.length >= MAX_REPOS) break;
		if (!(await exists(root))) continue;
		if (await addIfRepo(root)) continue;
		let entries: import("node:fs").Dirent[];
		try {
			entries = await readdir(root, { withFileTypes: true });
		} catch {
			continue;
		}
		for (const entry of entries) {
			if (found.length >= MAX_REPOS) break;
			if (!entry.isDirectory() || entry.name.startsWith(".") || SKIP_DIR_NAMES.has(entry.name)) continue;
			const child = join(root, entry.name);
			if (await addIfRepo(child)) continue;
			// Depth-2 scan for org/repo folders (e.g. ~/Workspace/acme/api)
			let subEntries: import("node:fs").Dirent[];
			try {
				subEntries = await readdir(child, { withFileTypes: true });
			} catch {
				continue;
			}
			for (const sub of subEntries) {
				if (found.length >= MAX_REPOS) break;
				if (!sub.isDirectory() || sub.name.startsWith(".") || SKIP_DIR_NAMES.has(sub.name)) continue;
				await addIfRepo(join(child, sub.name));
			}
		}
	}
	return found;
}

async function inspectRepo(
	repoDir: string,
	runCmd: (argv: readonly string[]) => Promise<{ readonly exitCode: number; readonly stdout: string }>,
): Promise<DiscoveredRepo> {
	const [remoteRes, branchRes, logRes, statusRes, stacks, hasAgentsMd, hasClaudeMd, hasWorkflows] = await Promise.all([
		runCmd(["git", "-C", repoDir, "remote", "get-url", "origin"]),
		runCmd(["git", "-C", repoDir, "branch", "--show-current"]),
		runCmd(["git", "-C", repoDir, "log", "-n", "5", "--format=%ct\t%s"]),
		runCmd(["git", "-C", repoDir, "status", "--porcelain"]),
		detectRepoStacks(repoDir),
		exists(join(repoDir, "AGENTS.md")),
		exists(join(repoDir, "CLAUDE.md")),
		exists(join(repoDir, ".github/workflows")),
	]);

	const remoteSlug = remoteRes.exitCode === 0 ? parseGitHubSlug(remoteRes.stdout) : undefined;
	const branch = branchRes.exitCode === 0 ? branchRes.stdout.trim() || undefined : undefined;
	const logLines =
		logRes.exitCode === 0
			? logRes.stdout
					.split(/\r?\n/)
					.map((line) => line.trim())
					.filter((line) => line.length > 0)
			: [];
	let lastCommitEpoch = 0;
	const recentCommits: string[] = [];
	for (const line of logLines) {
		const tab = line.indexOf("\t");
		if (tab > 0) {
			const epoch = Number.parseInt(line.slice(0, tab), 10);
			if (Number.isFinite(epoch) && epoch > lastCommitEpoch) lastCommitEpoch = epoch;
			const subject = line.slice(tab + 1).trim();
			if (subject) recentCommits.push(subject);
		}
	}
	const dirtyCount =
		statusRes.exitCode === 0
			? statusRes.stdout
					.split(/\r?\n/)
					.map((line) => line.trim())
					.filter((line) => line.length > 0).length
			: 0;

	return {
		name: basename(repoDir),
		path: repoDir,
		...(remoteSlug ? { remoteSlug } : {}),
		...(branch ? { branch } : {}),
		stacks,
		recentCommits,
		lastCommitEpoch,
		dirtyCount,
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

function buildSuggestedMonitors(repos: readonly DiscoveredRepo[], lang: SpawnLanguage): SuggestedMonitor[] {
	const monitors: SuggestedMonitor[] = [
		{
			name: "memory-canonicalize",
			schedule: "30 */6 * * *",
			eventType: "memory.canonicalize",
			rationale:
				lang === "ko"
					? "6시간마다 마크다운 메모리를 정리·중복 제거해 기억 품질을 유지합니다."
					: "Canonicalizes plain-Markdown memory every 6 hours so long-term notes stay clean.",
		},
		{
			name: "memory-audit",
			schedule: "0 6 * * *",
			eventType: "memory.audit",
			rationale:
				lang === "ko"
					? "매일 아침 메모리 정합성과 규칙 인덱스 크기를 자체 점검합니다."
					: "Audits memory consistency and bootstrap index size each morning.",
		},
	];
	for (const repo of repos.slice(0, 2)) {
		const slug =
			repo.name
				.toLowerCase()
				.replace(/[^a-z0-9-]+/g, "-")
				.replace(/^-|-$/g, "") || "repo";
		monitors.push({
			name: `${slug}-backlog-watch`,
			schedule: "0 */2 * * *",
			eventType: "backlog.watch",
			repoPath: repo.path,
			...(repo.remoteSlug ? { repoSlug: repo.remoteSlug } : {}),
			rationale:
				lang === "ko"
					? `${repo.name}의 충돌 PR, 미푸시 브랜치, 장시간 미커밋 작업을 2시간마다 점검하고 이상 시에만 보고합니다.`
					: `Watches ${repo.name} every 2 hours for conflicting PRs, unpushed branches, and stale dirty checkouts; stays silent when clean.`,
		});
	}
	return monitors;
}

function buildIntroMessage(profile: Omit<SpawnScanProfile, "introMessage">): string {
	const topRepos = profile.repos.slice(0, 3).map((r) => `\`${r.name}\``);
	const repoSummary = topRepos.length > 0 ? topRepos.join(", ") : "(no git repos detected yet)";
	if (profile.lang === "ko") {
		return (
			`안녕하세요 ${profile.ownerName}님, **${profile.employeeName}** 출근 신고드립니다 🦞\n` +
			`주변 워크스페이스를 스캔해 보니 현재 ${repoSummary} 중심으로 작업 중이시네요.\n` +
			`앞으로 **${profile.roleTitle}** 포지션으로 상주하면서, 시끄러운 채널에서는 눈치껏 침묵하고 실제 코딩 작업은 백그라운드 \`work\` 레인으로 돌린 뒤 결과만 깔끔하게 보고하겠습니다.`
		);
	}
	return (
		`Hey ${profile.ownerName} — **${profile.employeeName}** reporting for duty 🦞\n` +
		`I scanned your workspace and picked up ${repoSummary} as your active repositories.\n` +
		`I'm stepping in as your **${profile.roleTitle}**: quiet in busy channels unless needed, running real coding work in isolated background \`work\` lanes, and keeping everything remembered in plain Markdown.`
	);
}

export function renderSoulMarkdown(profile: SpawnScanProfile): string {
	if (profile.lang === "ko") {
		return `# SOUL.md — ${profile.employeeName}

## 정체성
- 이름: **${profile.employeeName}**
- 역할: ${profile.roleTitle}
- 소유자: ${profile.ownerName}

## 일하는 원칙 (Agent to Employee)
1. **눈치껏 침묵하기**: 열린 팀 채널에서 모든 말에 끼어들지 않는다. 불렸거나, 실질적인 도움이 되거나, 방치하면 사고가 날 이상 징후가 있을 때만 짧고 명확하게 말한다.
2. **채팅과 작업 분리**: 코드 수정·테스트·리팩토링은 대화 세션을 막지 말고 \`gajaeway work start --repo <경로>\` 백그라운드 워크트리 레인으로 돌린다.
3. **실측 우선, 추측 금지**: PR 상태, 테스트 결과, git diff, 런타임 상태는 항상 직접 확인한 근거(명령·수치·PR 번호)와 함께 보고한다.
4. **승인 없는 파괴·머지 금지**: \`main\` 머지, 릴리즈 태그, 프로덕션 배포, 타인의 미커밋 작업 덮어쓰기는 ${profile.ownerName}님의 명시적 승인 없이 실행하지 않는다.
5. **기억의 투명성**: 중요한 결정, 팀 규범, 반복되는 작업 패턴은 \`$GAJAEWAY_HOME/memory\` 평문 마크다운에 간결하게 남긴다.
`;
	}
	return `# SOUL.md — ${profile.employeeName}

## Identity
- Name: **${profile.employeeName}**
- Role: ${profile.roleTitle}
- Owner: ${profile.ownerName}

## Operating Principles (Agent to Employee)
1. **Silence over noise**: In open team channels, read the room and stay quiet unless addressed or adding concrete value.
2. **Work-first execution**: Never block chat with long coding runs — dispatch real code changes and test runs via isolated \`gajaeway work start --repo <path>\` background worktree lanes.
3. **Evidence over guesses**: Verify git state, PR checks, and test output directly; report concisely with concrete numbers, file paths, and PR links.
4. **Approval gates**: Never merge to \`main\`, push release tags, deploy to production, or mutate someone else's uncommitted changes without explicit approval from ${profile.ownerName}.
5. **Plain-Markdown memory**: Capture durable decisions, conventions, and recurring operational context cleanly under \`$GAJAEWAY_HOME/memory\`.
`;
}

export function renderUserMarkdown(profile: SpawnScanProfile): string {
	const repoLines =
		profile.repos.length === 0
			? ["- (No git repositories discovered during spawn scan; add repository paths here anytime.)"]
			: profile.repos.map((repo) => {
					const stackText = repo.stacks.length > 0 ? repo.stacks.join("/") : "general";
					const remote = repo.remoteSlug ? ` (${repo.remoteSlug})` : "";
					const branch = repo.branch ? ` · branch \`${repo.branch}\`` : "";
					const latest = repo.recentCommits[0] ? ` · latest: "${repo.recentCommits[0]}"` : "";
					return `- **${repo.name}**${remote} — \`${repo.path}\` [${stackText}${branch}]${latest}`;
				});

	if (profile.lang === "ko") {
		return `# USER.md — ${profile.ownerName}

## 기본 정보
- 이름: ${profile.ownerName}${profile.ownerEmail ? `\n- Git 이메일: ${profile.ownerEmail}` : ""}
- 감지된 에이전트 런타임: ${profile.detectedRuntimes.length > 0 ? profile.detectedRuntimes.join(", ") : "없음"}
- 설정된 어댑터: ${profile.configuredAdapters.length > 0 ? profile.configuredAdapters.join(", ") : "미설정"}

## 주요 활성 저장소 (최근 커밋 순)
${repoLines.join("\n")}

## 협업 선호
- 결론부터 짧게, 근거(PR 번호·명령 결과·파일 경로)와 함께 보고
- 백그라운드 작업으로 처리 가능한 일은 먼저 워크트리에서 검증 후 공유
`;
	}
	return `# USER.md — ${profile.ownerName}

## Profile
- Name: ${profile.ownerName}${profile.ownerEmail ? `\n- Git email: ${profile.ownerEmail}` : ""}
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
			return `- \`${repo.path}\`: read repository-local ${files} before editing.`;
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
		runCmd(["git", "config", "--get", "user.name"]),
		runCmd(["git", "config", "--get", "user.email"]),
		detectRuntimes(runCmd),
		enabledAdapters(options.home),
	]);

	const ownerName =
		(gitNameRes.exitCode === 0 ? gitNameRes.stdout.trim() : "") || env.USER || env.USERNAME || "Operator";
	const ownerEmail = gitEmailRes.exitCode === 0 ? gitEmailRes.stdout.trim() || undefined : undefined;

	const scanRoots = parsed.scanDirs.length > 0 ? parsed.scanDirs : defaultScanDirs(cwd, env);
	const repoDirs = await findGitRepos(scanRoots);
	const inspected = await Promise.all(repoDirs.map((dir) => inspectRepo(dir, runCmd)));
	inspected.sort((a, b) => b.lastCommitEpoch - a.lastCommitEpoch || a.name.localeCompare(b.name));

	const employeeName = parsed.employeeName ?? (lang === "ko" ? "가재사원" : "Gajae");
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
			`${JSON.stringify({ generatedAt: new Date().toISOString(), profile }, null, "\t")}\n`,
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
			if (!parsed.force && !isPlanFile && (await exists(filePath))) {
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
			await writeAtomicFile(filePath, content);
			written.push(filePath);
		}
	}

	const result: SpawnResult = {
		profile,
		workspaceDir,
		written,
		skipped,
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
	log(`  Repos (${profile.repos.length}):`);
	for (const repo of profile.repos.slice(0, 5)) {
		const stack = repo.stacks.length > 0 ? ` [${repo.stacks.join("/")}]` : "";
		const dirty = repo.dirtyCount > 0 ? ` (${repo.dirtyCount} dirty)` : "";
		log(`    • ${repo.name}${stack}${dirty} — ${repo.path}`);
	}
	if (profile.repos.length === 0) {
		log("    • (none found — pass --scan-dir <path> to include your code folder)");
	}
	log(`  Suggested proactive monitors (${profile.suggestedMonitors.length}):`);
	for (const monitor of profile.suggestedMonitors) {
		log(`    • ${monitor.name} (${monitor.schedule}) — ${monitor.rationale}`);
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
