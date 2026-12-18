import { acquirePathGuard } from "../../src/index";

const [path] = process.argv.slice(2);
const guard = await acquirePathGuard(path as string);
if (!guard) {
	console.log("locked");
	process.exit(1);
}
console.log("held");
setInterval(() => {}, 1 << 30);
