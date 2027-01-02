import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";

type FakeNode = {
	tagName: string;
	textContent: string;
	className: string;
	disabled: boolean;
	attributes: Map<string, string>;
	children: FakeNode[];
	onclick?: () => unknown;
	setAttribute(name: string, value: string): void;
	append(...children: unknown[]): void;
	replaceChildren(...children: unknown[]): void;
	querySelectorAll(): FakeNode[];
	remove(): void;
};

function fakeNode(tagName = ""): FakeNode {
	const node: FakeNode = {
		tagName,
		textContent: "",
		className: "",
		disabled: false,
		attributes: new Map(),
		children: [],
		setAttribute(name, value) {
			node.attributes.set(name, value);
		},
		append(...children) {
			for (const child of children) {
				if (child === undefined || child === false) continue;
				if (typeof child === "string") node.children.push(Object.assign(fakeNode(), { textContent: child }));
				else if (child !== null && typeof child === "object") node.children.push(child as FakeNode);
			}
		},
		replaceChildren(...children) {
			node.children = [];
			node.append(...children);
		},
		querySelectorAll() {
			return [];
		},
		remove() {},
	};
	return node;
}

function buttons(node: FakeNode, found: FakeNode[] = []): FakeNode[] {
	if (node.tagName === "BUTTON") found.push(node);
	for (const child of node.children) buttons(child, found);
	return found;
}

async function loadUi(gajaes: readonly { name: string; state: string }[]) {
	const page = fakeNode("DIV");
	const calls: { path: string; method: string }[] = [];
	const document = {
		hidden: false,
		getElementById: (id: string) => (id === "page" ? page : null),
		createElement: (tag: string) => fakeNode(tag.toUpperCase()),
	};
	const location = { hash: "#test-token", href: "" };
	const window = {};
	const fetch = async (url: string | URL, init?: { method?: string }) => {
		const path = String(url).replace(/^\/api\//, "");
		calls.push({ path, method: init?.method ?? "GET" });
		const body =
			path === "state"
				? { places: [{ id: "local", kind: "local", state: "ready" }], vault: [] }
				: path === "gajaes/local"
					? { gajaes }
					: {};
		return { ok: true, status: 200, json: async () => body };
	};
	const html = readFileSync(join(import.meta.dir, "../src/ui.html"), "utf8");
	const start = html.indexOf('<script type="module">');
	if (start < 0) throw new Error("module script is missing");
	const bodyStart = start + '<script type="module">'.length;
	const bodyEnd = html.indexOf("</script>", bodyStart);
	if (bodyEnd < 0) throw new Error("module script is unterminated");
	const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor as new (
		...args: string[]
	) => (...values: unknown[]) => Promise<void>;
	const run = new AsyncFunction(
		"location",
		"document",
		"window",
		"fetch",
		"setInterval",
		"MutationObserver",
		"requestAnimationFrame",
		"navigator",
		"confirm",
		html.slice(bodyStart, bodyEnd),
	);
	await run(
		location,
		document,
		window,
		fetch,
		() => 0,
		class {},
		() => {},
		{},
		() => true,
	);
	return { calls, page };
}

test("a broken local VM offers a non-destructive recovery action that starts it", async () => {
	const { calls, page } = await loadUi([{ name: "red", state: "broken" }]);
	const repair = buttons(page).find((candidate) => candidate.textContent === "복구");
	expect(repair).toBeDefined();
	await repair?.onclick?.();
	expect(calls).toContainEqual({ path: "gajaes/local/red/start", method: "POST" });
});
