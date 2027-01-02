import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AVATARS } from "../../cli/src/avatar";
import { setSlackIcon } from "../src/messenger";
import { COLORS, type Color, ColorBook, colorOf, pickColor, pictureOf } from "../src/picture";
import { type GajaeRuntime, runCommand } from "../src/runtime";

test("the first gajae is the brand red and no colour repeats until all are used", () => {
	const used: Color[] = [];
	for (let i = 0; i < COLORS.length; i++) used.push(pickColor(`gajae-${i}`, used));
	expect(used[0]).toBe("coral");
	expect(new Set(used).size).toBe(COLORS.length);
	expect(pickColor("next", [...used, "coral"])).toBe("tangerine");
});

test("a name that is a colour gets it only while it is free", () => {
	expect(pickColor("blue", ["coral"])).toBe("cobalt");
	expect(pickColor("blue", ["coral", "cobalt"])).toBe("tangerine");
});

test("a gajae keeps the picture it already has, and its colour is recognised", async () => {
	const home = mkdtempSync(join(tmpdir(), "fleet-picture-"));
	const runtime = {
		exec: (_name: string, command: readonly string[], stdin?: string) =>
			runCommand(["env", `HOME=${home}`, ...command], stdin),
	} as unknown as GajaeRuntime;
	try {
		const first = await pictureOf(runtime, "red", "mint");
		expect(first).toEqual(new Uint8Array(await Bun.file(AVATARS.mint).bytes()));
		expect(await pictureOf(runtime, "red", "pink")).toEqual(first);
		expect(await colorOf(createHash("sha256").update(first).digest("hex"))).toBe("mint");
		expect(await colorOf("somebody else's picture")).toBeUndefined();
	} finally {
		rmSync(home, { recursive: true, force: true });
	}
});

test("gajaes made at the same moment get different colours", async () => {
	const book = new ColorBook();
	const colors = await Promise.all(["a", "b", "c"].map((name) => book.claim(`local/${name}`, name)));
	expect(colors).toEqual(["coral", "tangerine", "lemon"]);
});

test("colours survive a restart of the app and are released on delete", async () => {
	const dir = mkdtempSync(join(tmpdir(), "fleet-colors-"));
	try {
		const path = join(dir, "colors.json");
		await new ColorBook(path).set("local/red", "sky");
		const book = new ColorBook(path);
		expect([...(await book.all())]).toEqual([["local/red", "sky"]]);
		await book.set("local/red", undefined);
		expect((await new ColorBook(path).all()).size).toBe(0);
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("the Slack icon is uploaded as a file and a refusal names only Slack's code", async () => {
	let form: FormData | undefined;
	const reply = (body: object) => async (_url: string, init?: RequestInit) => {
		form = init?.body as FormData;
		return Response.json(body);
	};
	await setSlackIcon(reply({ ok: true }), "xoxe.xoxp-secret", "A1", new Uint8Array([1, 2, 3]));
	expect(form?.get("app_id")).toBe("A1");
	expect((form?.get("file") as File).size).toBe(3);
	await expect(
		setSlackIcon(reply({ ok: false, error: "no_permission" }), "xoxe.xoxp-secret", "A1", new Uint8Array([1])),
	).rejects.toThrow(/^Slack apps\.icon\.set: no_permission$/);
});
