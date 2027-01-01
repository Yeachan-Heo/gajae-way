import { acquirePathGuard, type PathGuardPhase } from "../../src/lease";

const [path, action = ""] = process.argv.slice(2);
const separator = action.indexOf(":");
const mode = separator === -1 ? action : action.slice(0, separator);
const phase = separator === -1 ? undefined : action.slice(separator + 1);
const crash = async (current: PathGuardPhase) => {
	if (current !== phase) return;
	console.log(`phase ${current}`);
	await Bun.sleep(20);
	process.kill(process.pid, "SIGKILL");
};
const guard = await acquirePathGuard(path as string, crash);
if (!guard) {
	console.log("locked");
	process.exit(1);
}
console.log("held");
if (mode === "release") {
	await guard.release();
	console.log("released");
	process.exit(0);
}
setInterval(() => {}, 1 << 30);
