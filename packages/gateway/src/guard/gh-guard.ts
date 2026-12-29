import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { delimiter, join, resolve } from "node:path";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

/** Probe only the already-installed lane wrapper. Never return CLI output or credentials. */
export async function probeLaneGitHubAuth(
	home: string,
	laneId: string,
): Promise<"authenticated" | "unauthenticated" | "unavailable"> {
	const hash = createHash("sha256").update(laneId).digest("hex");
	const gh = join(home, "lane-gh", hash, "bin", "gh");
	try {
		const { stdout } = await execFileAsync(gh, ["api", "--hostname", "github.com", "user", "--jq", ".login"], {
			timeout: 10_000,
			maxBuffer: 16_384,
		});
		return /^[a-z\d](?:[a-z\d-]{0,37}[a-z\d])?$/i.test(stdout.trim()) ? "authenticated" : "unavailable";
	} catch (error) {
		const stderr = typeof error === "object" && error !== null && "stderr" in error ? String(error.stderr) : "";
		return /not logged into|gh auth login|HTTP 401|bad credentials/i.test(stderr) ? "unauthenticated" : "unavailable";
	}
}

const tokenVariables = ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"];
const marker = "# gajaeway lane guard: POSIX shell\n";

function quote(value: string): string {
	return `'${value.replaceAll("'", "'\\''")}'`;
}

function privateDirectory(path: string): void {
	mkdirSync(path, { recursive: true, mode: 0o700 });
	if (!lstatSync(path).isDirectory() || lstatSync(path).isSymbolicLink()) {
		throw new Error(`Lane guard directory is not a directory: ${path}`);
	}
	chmodSync(path, 0o700);
}

const ghPolicy = `
check_gh() {
  # Consume global options before interpreting the command.
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -R|--repo|--hostname) [ "$#" -ge 2 ] || deny; shift 2 ;;
      --repo=*|--hostname=*|-R?*) shift ;;
      --) shift; break ;;
      -*) deny ;;
      *) break ;;
    esac
  done
  [ "$#" -gt 0 ] || return 0
  case "$1" in
    pr)
      shift
      for arg do
        case "$arg" in merge) deny ;; esac
      done
      ;;
    api)
      shift
      for arg do
        case "$arg" in
          *mergePullRequest*|*mergeBranch*|*enablePullRequestAutoMerge*|*enqueuePullRequest*|*/merge|*/merge/*|*/merge\\?*|*/merge#*|*/merge-async*|*/merges|*/merges/*|*/merges\\?*|*/merges#*|*/merge-queue*|*/merge_queue*|*/enqueue*|*/auto_merge*|*/auto-merge*|*/agent-merge*) deny ;;
          --input|--input=*|*=@*|*%*|*\\\\*) deny ;;
        esac
      done
      ;;
  esac
}
check_gh "$@"
`;

const gitPolicy = `
check_ref() {
  ref=$1
  case "$ref" in +*) ref=\${ref#+} ;; esac
  case "$ref" in *:*) ref=\${ref#*:} ;; esac
  case "$ref" in refs/heads/*) ref=\${ref#refs/heads/} ;; refs/*) deny ;; esac
  case "$ref" in
    ''|main|dev|HEAD|@|*:*|*\\**|*\\?*|*\\[*|*\\]*|*\\\\*|*..*|*@{*|-*|/*|*/|*//*|*.lock|*[!a-zA-Z0-9_./-]*) deny ;;
  esac
}
check_git() {
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -C|--git-dir|--work-tree|--namespace) [ "$#" -ge 2 ] || deny; shift 2 ;;
      --git-dir=*|--work-tree=*|--namespace=*|--no-pager|--paginate|--bare) shift ;;
      --) shift; break ;;
      -*) deny ;;
      *) break ;;
    esac
  done
  [ "$#" -gt 0 ] || return 0
  [ "$1" = push ] || return 0
  shift
  remote=no
  refs=0
  options=yes
  for arg do
    if [ "$options" = yes ]; then
      case "$arg" in
        --) options=no; continue ;;
        -f|--force|-u|--set-upstream|--force-with-lease|--force-with-lease=*|--force-if-includes|--atomic|--dry-run|-n|--porcelain|--verbose|-v|--quiet|-q|--no-verify|--no-thin|--thin|--progress|--signed|--signed=*) continue ;;
        -*) deny ;;
      esac
    fi
    if [ "$remote" = no ]; then
      remote=yes
    else
      check_ref "$arg"
      refs=$((refs + 1))
    fi
  done
  [ "$remote" = yes ] && [ "$refs" -gt 0 ] || deny
}
check_git "$@"
`;

/** Install advisory PATH guards; absolute executable paths are not a sandbox boundary. */
export function installLaneGuard(home: string, laneId: string): { env: Record<string, string>; unsetEnv: string[] } {
	const root = resolve(home, "lane-gh");
	privateDirectory(root);
	const config = join(root, createHash("sha256").update(laneId).digest("hex"));
	privateDirectory(config);
	// Strip previously installed guards so nested installations cannot recurse.
	const originalPath = (process.env.PATH ?? "/usr/bin:/bin")
		.split(delimiter)
		.filter((entry) => {
			try {
				return readFileSync(join(entry, ".lane-guard"), "utf8") !== marker;
			} catch {
				return true;
			}
		})
		.join(delimiter);
	const bin = join(config, "bin");
	privateDirectory(bin);
	// Stage privately on the same filesystem so each rename publishes a complete file.
	const staging = mkdtempSync(join(bin, ".install-"));
	try {
		const markerTemporary = join(staging, ".lane-guard");
		writeFileSync(markerTemporary, marker, { mode: 0o600 });
		renameSync(markerTemporary, join(bin, ".lane-guard"));
		for (const command of ["gh", "git"] as const) {
			const script = `#!/bin/sh\n${marker}deny() { printf '%s\\n' '${command}: lane policy forbids merge or protected/ambiguous push operations' >&2; exit 1; }\n${command === "gh" ? ghPolicy : gitPolicy}\nPATH=${quote(originalPath)}\nexport PATH\nGH_CONFIG_DIR=${quote(config)}\nexport GH_CONFIG_DIR\nunset ${tokenVariables.join(" ")}\nexec ${command} "$@"\n`;
			const temporary = join(staging, command);
			writeFileSync(temporary, script, { mode: 0o700 });
			renameSync(temporary, join(bin, command));
		}
	} finally {
		rmSync(staging, { recursive: true, force: true });
	}
	return {
		env: { PATH: `${bin}${delimiter}${originalPath}`, GH_CONFIG_DIR: config },
		unsetEnv: [...tokenVariables],
	};
}
