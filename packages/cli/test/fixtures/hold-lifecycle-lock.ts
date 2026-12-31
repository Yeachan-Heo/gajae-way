import { tryLockFile } from "@gajae-gateway/home";

// argv: <lock-path> [--child]
const [lockPath, ...flags] = process.argv.slice(2);
if (!lockPath) throw new Error("usage: hold-lifecycle-lock <lock-path> [--child]");

let lock = await tryLockFile(lockPath);
while (!lock) {
	await Bun.sleep(10);
	lock = await tryLockFile(lockPath);
}
console.log("locked");
if (flags.includes("--child")) {
	const child = Bun.spawn(["sleep", "60"], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
	console.log(`child ${child.pid}`);
}
setInterval(() => {}, 1 << 30);
