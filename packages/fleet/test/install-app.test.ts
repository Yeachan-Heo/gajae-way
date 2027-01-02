import { expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const RELEASES = "https://github.com/Yeachan-Heo/gajae-way/releases";
const asset = (tag: string) => `${RELEASES}/download/${tag}/Gajae-macos-arm64.zip`;

/** Runs the installer with stubbed tools and returns what it downloaded. */
async function install(stableHasApp: boolean, env: Record<string, string> = {}): Promise<string> {
	const dir = mkdtempSync(join(tmpdir(), "install-app-url-"));
	try {
		const bin = join(dir, "bin");
		mkdirSync(bin);
		const list = [asset("v2.0.0-beta.2"), asset("v2.0.0-beta.1")].map((url) => `"browser_download_url": "${url}"`);
		const stubs: Record<string, string> = {
			curl: `for last; do :; done
case "$*" in
	*api.github.com*) printf '%s\\n' '${list.join("' '")}' ;;
	-fsIL*) exit ${stableHasApp ? 0 : 22} ;;
	*) for word; do case "$word" in http*|file*) echo "$word" > "${dir}/url" ;; esac; done ;;
esac`,
			codesign: "exit 0",
			pgrep: "exit 1",
			open: "exit 0",
			ditto: 'mkdir -p "$4/Gajae.app"',
		};
		for (const [name, body] of Object.entries(stubs))
			writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
		const child = Bun.spawn(["sh", join(import.meta.dir, "../../../scripts/install-app.sh")], {
			env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GAJAE_APP_DIR: join(dir, "apps"), ...env },
			stdout: "ignore",
			stderr: "inherit",
		});
		expect(await child.exited).toBe(0);
		return readFileSync(join(dir, "url"), "utf8").trim();
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
}

test.if(process.platform === "darwin" && process.arch === "arm64" && !existsSync("/Applications/Gajae.app"))(
	"an app in the user's own Applications folder is updated there",
	async () => {
		const home = mkdtempSync(join(tmpdir(), "install-app-home-"));
		try {
			const app = join(home, "Applications", "Gajae.app");
			mkdirSync(app, { recursive: true });
			writeFileSync(join(app, "version"), "old");
			await install(true, { HOME: home, GAJAE_APP_DIR: "" });
			expect(existsSync(app)).toBe(true);
			expect(existsSync(join(app, "version"))).toBe(false);
		} finally {
			rmSync(home, { recursive: true, force: true });
		}
	},
	30_000,
);

test.if(process.platform === "darwin" && process.arch === "arm64")(
	"the installer prefers a stable app, falls back to the newest beta, and obeys a chosen version",
	async () => {
		expect(await install(true)).toBe(`${RELEASES}/latest/download/Gajae-macos-arm64.zip`);
		expect(await install(false)).toBe(asset("v2.0.0-beta.2"));
		expect(await install(true, { GAJAE_APP_VERSION: "v2.0.0-beta.1" })).toBe(asset("v2.0.0-beta.1"));
		expect(await install(false, { GAJAE_APP_URL: "file:///tmp/app.zip" })).toBe("file:///tmp/app.zip");
	},
	30_000,
);
