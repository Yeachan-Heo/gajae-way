#!/usr/bin/env bun
import { appendFileSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { openBrowserUrl } from "../../cli/src/browser";
import { discoverLoginPath } from "../../cli/src/services";
import { AsideBridge } from "./bridge";
import { LimaRuntime } from "./lima";
import { FileOwnership } from "./ownership";
import { Places } from "./places";
import { runCommand } from "./runtime";
import { startFleetServer } from "./server";
import { Vault } from "./vault";

const USAGE = "usage: gajaeway-fleet [--no-open]";

const args = process.argv.slice(2);
if (args.some((argument) => argument !== "--no-open")) {
	console.error(USAGE);
	process.exit(2);
}
// An app launched from Finder lacks the user's PATH, which holds kubectl and the
// sign-in helpers that kubeconfigs call. Bundled tools stay first.
process.env.PATH = [process.env.PATH, await discoverLoginPath()].filter(Boolean).join(":");

const home = join(homedir(), ".gajaeway-fleet");
// ssh puts its connection sockets here before anything else is saved.
await mkdir(home, { recursive: true, mode: 0o700 });
const placesPath = join(home, "places.json");
const local = Bun.which("limactl", { PATH: process.env.PATH })
	? new LimaRuntime(
			"gajaebase",
			runCommand,
			"limactl",
			new FileOwnership(placesPath).forPlace("lima"),
			join(home, "lima-build.lock"),
		)
	: undefined;
const aside = Bun.which("aside", { PATH: `${process.env.PATH}:${join(homedir(), ".local", "bin")}` });
const bridge = local && aside ? new AsideBridge(local, aside, home) : undefined;
const server = startFleetServer({
	...(bridge ? { bridge } : {}),
	onError: (path, message) =>
		appendFileSync(join(home, "errors.log"), `${new Date().toISOString()} ${path} ${message}\n`, { mode: 0o600 }),
	colorsPath: join(home, "colors.json"),
	places: new Places(placesPath, local),
	vault: new Vault(join(home, "vault.json")),
});
console.log(server.url);
if (args.length === 0) await openBrowserUrl(server.url);
if (bridge) {
	const reconcile = () =>
		void bridge.reconcile().catch((error: Error) => console.error(`aside bridge: ${error.message}`));
	reconcile();
	setInterval(reconcile, 5_000);
}
for (const signal of ["SIGINT", "SIGTERM"] as const)
	process.once(signal, () => void Promise.all([server.stop(), bridge?.stop()]).then(() => process.exit(0)));
